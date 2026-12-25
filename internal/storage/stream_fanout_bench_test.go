package storage

import (
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// BenchmarkStreamFanOut measures what one published event costs the write
// path as a function of the number of stream subscribers (#218). The fan-out
// runs under the store's write lock, inside every accepted Put and every
// swept expiry, so this time is added to every write while that many viewers
// are connected. The default subscriber limit was sized from it.
//
// Two cases bracket a real node. "queued" sends into queues nobody is
// waiting on: the cost of the map walk and one buffered channel send per
// subscriber, the floor. "parked" has one goroutine per subscriber blocked
// in a receive, as an idle stream handler is, so each send also has to make
// a goroutine runnable; that is the usual state of a node whose viewers keep
// up. Only the publishLocked calls are timed, with the lock already held.
// The parked case waits, untimed, for every subscriber to take each event
// before the next, so no queue fills and nobody is dropped.
func BenchmarkStreamFanOut(b *testing.B) {
	for _, subscribers := range []int{1, 8, 32, 64, 256, 1024} {
		for _, receivers := range []string{"queued", "parked"} {
			b.Run(fmt.Sprintf("subscribers=%d/%s", subscribers, receivers), func(b *testing.B) {
				store := newMemoryStoreWithoutWorker(0)
				if err := store.SetStreamSubscriberLimit(subscribers); err != nil {
					b.Fatal(err)
				}
				subscriptions := make([]*Subscription, subscribers)
				for index := range subscriptions {
					_, subscription, err := store.Subscribe()
					if err != nil {
						b.Fatal(err)
					}
					subscriptions[index] = subscription
				}
				event := Event{Kind: "put", Entry: StreamEntry{Key: "benchmark-key", Payload: make([]byte, 128), Size: 128}}

				var eventsReceived atomic.Int64
				var receiversDone sync.WaitGroup
				if receivers == "parked" {
					for _, subscription := range subscriptions {
						receiversDone.Add(1)
						go func() {
							defer receiversDone.Done()
							for {
								select {
								case <-subscription.Events():
									eventsReceived.Add(1)
								case <-subscription.Done():
									return
								}
							}
						}()
					}
				}

				var timeInFanOut time.Duration
				b.ResetTimer()
				for published := 0; published < b.N; published++ {
					store.mutex.Lock()
					started := time.Now()
					store.publishLocked(event)
					timeInFanOut += time.Since(started)
					store.mutex.Unlock()

					if receivers == "parked" {
						for eventsReceived.Load() < int64(published+1)*int64(subscribers) {
							runtime.Gosched()
						}
					} else if (published+1)%StreamQueueSize == 0 {
						for _, subscription := range subscriptions {
							for len(subscription.events) > 0 {
								<-subscription.events
							}
						}
					}
				}
				b.StopTimer()

				store.mutex.RLock()
				stillSubscribed := len(store.subscribers)
				store.mutex.RUnlock()
				if stillSubscribed != subscribers {
					b.Fatalf("%d of %d subscribers left: a queue filled, so the timing is not of a full fan-out", stillSubscribed, subscribers)
				}
				store.Close()
				receiversDone.Wait()
				b.ReportMetric(float64(timeInFanOut.Nanoseconds())/float64(b.N), "ns/fan-out")
				b.ReportMetric(float64(timeInFanOut.Nanoseconds())/float64(b.N)/float64(subscribers), "ns/subscriber")
			})
		}
	}
}
