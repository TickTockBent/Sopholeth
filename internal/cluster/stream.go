package cluster

import (
	"errors"

	"sopholeth/internal/storage"
)

// Subscribe observes storage acceptance for both client and replicated writes.
func (cn *ClusterNode) Subscribe() (storage.Snapshot, *storage.Subscription, error) {
	if store, ok := cn.store.(interface {
		Subscribe() (storage.Snapshot, *storage.Subscription, error)
	}); ok {
		return store.Subscribe()
	}
	return storage.Snapshot{}, nil, storage.ErrStoreClosed
}

// streamLimitedStore is a store whose subscriber limit can be set and read.
// The store holds the one copy of the limit; the HTTP stream handler reads
// it from here, so the two checks cannot disagree.
type streamLimitedStore interface {
	SetStreamSubscriberLimit(limit int) error
	StreamSubscriberLimit() int
}

// SetStreamSubscriberLimit sets how many stream subscribers the node allows
// at once (NODE_STREAM_SUBSCRIBERS). It must be positive.
func (cn *ClusterNode) SetStreamSubscriberLimit(limit int) error {
	if store, ok := cn.store.(streamLimitedStore); ok {
		return store.SetStreamSubscriberLimit(limit)
	}
	return errors.New("this store does not serve stream subscribers")
}

// StreamSubscriberLimit is how many stream subscribers the node allows at
// once; zero when the store serves none.
func (cn *ClusterNode) StreamSubscriberLimit() int {
	if store, ok := cn.store.(streamLimitedStore); ok {
		return store.StreamSubscriberLimit()
	}
	return 0
}
