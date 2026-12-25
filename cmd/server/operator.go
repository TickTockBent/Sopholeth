package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"time"

	"github.com/gorilla/mux"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"sopholeth/internal/logging"
)

// The operator listener (#222) is a second HTTP listener for the operator's
// own network. With NODE_OPERATOR_ADDR set it is the only place the node
// serves /v1/metrics and /v1/status, and the main listener answers 404 for
// both. With the setting unset there is no second listener and both paths
// stay on the main listener.
//
// What a directly reachable node reveals is then a node setting, not a
// property of whichever proxy happens to sit in front of it. The listener
// carries no data, key, topology, stream, gossip or bootstrap route.
const operatorAddressSetting = "NODE_OPERATOR_ADDR"

// defaultOperatorShutdownTimeout is how long shutdown waits for a request in
// flight on the operator listener before closing its connections. Like
// pprof, the listener has no data-plane work to finish, so a stalled scrape
// must not use up the main server's drain window.
const defaultOperatorShutdownTimeout = 2 * time.Second

// bindOperatorListener opens the operator listener, or returns nil when
// NODE_OPERATOR_ADDR is unset. main calls it right after the main listener
// is bound and before the node contacts any peer, so a bad or occupied
// address stops the node at startup instead of leaving metrics unreachable.
//
// The port must differ from the main HTTP port, and from the pprof port when
// pprof is enabled: the three listeners serve different things and cannot
// share one. Port 0 lets the operating system pick; the startup log shows
// the bound address.
func bindOperatorListener(configuredAddress string, mainHTTPPort int, pprofEnabled bool, pprofAddress string) (net.Listener, error) {
	if configuredAddress == "" {
		return nil, nil
	}
	_, portText, err := net.SplitHostPort(configuredAddress)
	if err != nil {
		return nil, fmt.Errorf("%s=%q is not a host:port address: %v", operatorAddressSetting, configuredAddress, err)
	}
	operatorPort, err := strconv.Atoi(portText)
	if err != nil || operatorPort < 0 || operatorPort > 65535 {
		return nil, fmt.Errorf("%s=%q: port %q is not a number from 0 to 65535", operatorAddressSetting, configuredAddress, portText)
	}
	if operatorPort != 0 {
		if operatorPort == mainHTTPPort {
			return nil, fmt.Errorf("%s=%q uses port %d, which is the node's main HTTP port; give the operator listener a port of its own",
				operatorAddressSetting, configuredAddress, operatorPort)
		}
		if pprofEnabled {
			if _, pprofPortText, pprofErr := net.SplitHostPort(pprofAddress); pprofErr == nil && pprofPortText == strconv.Itoa(operatorPort) {
				return nil, fmt.Errorf("%s=%q uses port %d, which is the pprof listener's port (NODE_PPROF_ADDR=%q); give the operator listener a port of its own",
					operatorAddressSetting, configuredAddress, operatorPort, pprofAddress)
			}
		}
	}
	listener, err := net.Listen("tcp", configuredAddress)
	if err != nil {
		return nil, fmt.Errorf("%s=%q: %v", operatorAddressSetting, configuredAddress, err)
	}
	return listener, nil
}

// operatorStartupLine is the one startup log line that says where
// /v1/metrics and /v1/status are served. boundAddress is nil when the
// operator listener is off.
func operatorStartupLine(boundAddress net.Addr) string {
	if boundAddress == nil {
		return fmt.Sprintf("Operator listener: off (%s unset); /v1/metrics and /v1/status are served on the main listener", operatorAddressSetting)
	}
	return fmt.Sprintf("Operator listener bound to %s serving /v1/metrics, /v1/status and /v1/health; the main listener answers 404 for /v1/metrics and /v1/status", boundAddress)
}

// operatorHandler serves the operator listener's three routes: metrics,
// status and health, GET only. It has none of the main router's middleware:
// no rate limiter, because the listener is for the operator's own network
// and a scrape must not be refused; and no CORS headers, because it is not
// for browsers. Every other path is answered 404.
func (s *HTTPServer) operatorHandler() http.Handler {
	operatorRouter := mux.NewRouter()
	operatorRouter.HandleFunc("/v1/metrics", promhttp.Handler().ServeHTTP).Methods(http.MethodGet)
	operatorRouter.HandleFunc("/v1/status", s.statusHandler).Methods(http.MethodGet)
	operatorRouter.HandleFunc("/v1/health", s.healthHandler).Methods(http.MethodGet)
	return operatorRouter
}

// operatorServer is the running operator listener: its HTTP server and the
// goroutine serving it.
type operatorServer struct {
	httpServer      *http.Server
	serveDone       chan struct{}
	shutdownTimeout time.Duration
}

// startOperatorServer serves the operator routes on listener and returns a
// handle for shutting the server down. It returns nil when listener is nil
// (the operator listener is off); shutdown on a nil handle does nothing.
//
// The timeouts are the main server's (http_limits.go). The write timeout
// there already covers a full handler run plus a slow reader, so a metrics
// scrape is not cut off.
func (s *HTTPServer) startOperatorServer(listener net.Listener) *operatorServer {
	if listener == nil {
		return nil
	}
	operator := &operatorServer{
		httpServer: &http.Server{
			Handler:           s.operatorHandler(),
			ReadHeaderTimeout: durationOr(s.readHeaderTimeout, defaultReadHeaderTimeout),
			ReadTimeout:       durationOr(s.requestReadTimeout, defaultRequestReadTimeout),
			WriteTimeout:      durationOrDefault(s.requestTimeout) + durationOr(s.responseWriteTimeout, defaultResponseWriteTimeout),
			IdleTimeout:       durationOr(s.idleTimeout, defaultIdleTimeout),
			MaxHeaderBytes:    headerHeadroomBytes,
		},
		serveDone:       make(chan struct{}),
		shutdownTimeout: defaultOperatorShutdownTimeout,
	}
	go func() {
		defer close(operator.serveDone)
		if err := operator.httpServer.Serve(listener); !errors.Is(err, http.ErrServerClosed) {
			logging.Warn("Operator listener error: %v", err)
		}
	}()
	return operator
}

// shutdown stops the operator listener and waits for its goroutine. A
// request still in flight after shutdownTimeout has its connection closed.
func (operator *operatorServer) shutdown() {
	if operator == nil {
		return
	}
	shutdownContext, cancelShutdown := context.WithTimeout(context.Background(), operator.shutdownTimeout)
	defer cancelShutdown()
	if err := operator.httpServer.Shutdown(shutdownContext); err != nil {
		logging.Warn("Operator listener did not drain within %s; closing its connections: %v", operator.shutdownTimeout, err)
		if closeErr := operator.httpServer.Close(); closeErr != nil {
			logging.Warn("Operator listener close error: %v", closeErr)
		}
	}
	<-operator.serveDone
}
