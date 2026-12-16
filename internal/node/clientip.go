package node

import (
	"fmt"
	"net/http"
	"net/netip"
	"strings"
)

// TrustedProxies is the set of source addresses whose forwarding headers
// the node believes. A request is attributed to a forwarded client only
// when the TCP peer that delivered it is in this set (#159). An empty set
// means forwarding headers are ignored and every request is attributed to
// its TCP peer.
type TrustedProxies struct {
	prefixes []netip.Prefix
}

// privateProxyRanges is what NODE_TRUST_PROXY=true means: a reverse proxy
// on the same host or private network (loopback, RFC 1918, IPv6 ULA and
// link-local). A proxy at a public address must be named explicitly.
var privateProxyRanges = []string{
	"127.0.0.0/8",
	"10.0.0.0/8",
	"172.16.0.0/12",
	"192.168.0.0/16",
	"169.254.0.0/16",
	"::1/128",
	"fc00::/7",
	"fe80::/10",
}

// ParseTrustedProxies reads a NODE_TRUST_PROXY value:
//
//   - "" or "false": trust no proxy (the default);
//   - "true": trust proxies at loopback and private-network addresses;
//   - otherwise a comma-separated list of IP addresses and CIDR prefixes.
//
// An entry that is neither an address nor a prefix is an error, so a typo
// cannot silently disable or widen trust.
func ParseTrustedProxies(value string) (TrustedProxies, error) {
	trimmedValue := strings.TrimSpace(value)
	switch {
	case trimmedValue == "" || strings.EqualFold(trimmedValue, "false"):
		return TrustedProxies{}, nil
	case strings.EqualFold(trimmedValue, "true"):
		return mustParsePrefixes(privateProxyRanges), nil
	}

	var trusted TrustedProxies
	for _, rawEntry := range strings.Split(trimmedValue, ",") {
		entry := strings.TrimSpace(rawEntry)
		if entry == "" {
			continue
		}
		if strings.Contains(entry, "/") {
			prefix, err := netip.ParsePrefix(entry)
			if err != nil {
				return TrustedProxies{}, fmt.Errorf("invalid trusted proxy prefix %q: %w", entry, err)
			}
			prefix = netip.PrefixFrom(prefix.Addr().Unmap(), unmappedBits(prefix))
			trusted.prefixes = append(trusted.prefixes, prefix.Masked())
			continue
		}
		addr, err := netip.ParseAddr(entry)
		if err != nil {
			return TrustedProxies{}, fmt.Errorf("invalid trusted proxy address %q: %w", entry, err)
		}
		addr = addr.Unmap().WithZone("")
		trusted.prefixes = append(trusted.prefixes, netip.PrefixFrom(addr, addr.BitLen()))
	}
	if len(trusted.prefixes) == 0 {
		return TrustedProxies{}, fmt.Errorf("NODE_TRUST_PROXY %q names no proxies", value)
	}
	return trusted, nil
}

// unmappedBits converts the length of an IPv4-mapped IPv6 prefix
// (::ffff:a.b.c.d/N, N >= 96) to its IPv4 length so it matches unmapped
// peer addresses.
func unmappedBits(prefix netip.Prefix) int {
	if prefix.Addr().Is4In6() && prefix.Bits() >= 96 {
		return prefix.Bits() - 96
	}
	return prefix.Bits()
}

func mustParsePrefixes(rawPrefixes []string) TrustedProxies {
	var trusted TrustedProxies
	for _, rawPrefix := range rawPrefixes {
		trusted.prefixes = append(trusted.prefixes, netip.MustParsePrefix(rawPrefix))
	}
	return trusted
}

// Enabled reports whether any proxy is trusted.
func (trusted TrustedProxies) Enabled() bool { return len(trusted.prefixes) > 0 }

// String lists the trusted prefixes for the startup log.
func (trusted TrustedProxies) String() string {
	if !trusted.Enabled() {
		return "none"
	}
	prefixStrings := make([]string, len(trusted.prefixes))
	for index, prefix := range trusted.prefixes {
		prefixStrings[index] = prefix.String()
	}
	return strings.Join(prefixStrings, ",")
}

func (trusted TrustedProxies) contains(addr netip.Addr) bool {
	for _, prefix := range trusted.prefixes {
		if prefix.Contains(addr) {
			return true
		}
	}
	return false
}

// clientAddr returns the address a request is attributed to.
//
// The TCP peer is the only fact the node observes directly. Forwarding
// headers are consulted only when that peer is a trusted proxy. X-Forwarded-For
// is read right to left, because each proxy appends the address it received
// the request from: entries left of the first untrusted address were written
// by the client and are ignored. If every entry is trusted, the leftmost is
// used. A malformed entry stops the walk and the request is attributed to
// the trusted hop that passed it on. X-Real-IP is used only when there is no
// X-Forwarded-For, and only if it parses.
//
// The second result is false when the TCP peer address cannot be parsed
// (which net/http does not produce for TCP listeners).
func (trusted TrustedProxies) clientAddr(request *http.Request) (netip.Addr, bool) {
	peerAddr, ok := parseHostAddr(request.RemoteAddr)
	if !ok {
		return netip.Addr{}, false
	}
	if !trusted.contains(peerAddr) {
		return peerAddr, true
	}

	if forwardedValues := request.Header.Values("X-Forwarded-For"); len(forwardedValues) > 0 {
		hops := strings.Split(strings.Join(forwardedValues, ","), ",")
		attributedAddr := peerAddr
		for hopIndex := len(hops) - 1; hopIndex >= 0; hopIndex-- {
			hopAddr, ok := parseHostAddr(strings.TrimSpace(hops[hopIndex]))
			if !ok {
				return attributedAddr, true
			}
			attributedAddr = hopAddr
			if !trusted.contains(hopAddr) {
				break
			}
		}
		return attributedAddr, true
	}

	if realIP, ok := parseHostAddr(strings.TrimSpace(request.Header.Get("X-Real-IP"))); ok {
		return realIP, true
	}
	return peerAddr, true
}

// parseHostAddr accepts "addr", "addr:port", "[v6addr]" and "[v6addr]:port",
// and returns the address unmapped and without zone.
func parseHostAddr(value string) (netip.Addr, bool) {
	if value == "" {
		return netip.Addr{}, false
	}
	if addrPort, err := netip.ParseAddrPort(value); err == nil {
		return normalizeAddr(addrPort.Addr()), true
	}
	if strings.HasPrefix(value, "[") && strings.HasSuffix(value, "]") {
		value = value[1 : len(value)-1]
	}
	addr, err := netip.ParseAddr(value)
	if err != nil {
		return netip.Addr{}, false
	}
	return normalizeAddr(addr), true
}

func normalizeAddr(addr netip.Addr) netip.Addr {
	return addr.Unmap().WithZone("")
}

// rateLimitKey maps a client address to the bucket it shares (#221).
// IPv4 clients (including IPv4-mapped IPv6) get one bucket per address.
// IPv6 clients are aggregated by /64, the smallest allocation a subscriber
// normally holds, so rotating source addresses within it gains nothing.
func rateLimitKey(addr netip.Addr) netip.Prefix {
	if !addr.IsValid() {
		return netip.Prefix{}
	}
	addr = normalizeAddr(addr)
	if addr.Is4() {
		return netip.PrefixFrom(addr, 32)
	}
	prefix, _ := addr.Prefix(ipv6ClientPrefixBits)
	return prefix
}

const ipv6ClientPrefixBits = 64
