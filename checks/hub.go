package checks

import (
	"sync"
	"sync/atomic"
)

// subscriptionBufferSize is the per-subscriber send buffer. It absorbs short
// scheduling bursts (a check may emit hundreds of findings in a tight loop)
// so a result never has to wait on a slow consumer.
const subscriptionBufferSize = 1024

// Subscription is one live WebSocket (or any other) result consumer.
//
// Each subscription owns an independent buffered channel: every subscriber
// receives every result (fan-out), and one slow or dead subscriber can never
// block the producers or the other subscribers. The channel is never closed by
// the hub: lifecycle is owned by the consumer (the WebSocket handler), which
// stops selecting on it and lets it be garbage collected after Unsubscribe.
type Subscription struct {
	ID uint64
	ch chan ResultItem
}

// Hub is a concurrency-safe fan-out broker for ResultItem values.
type Hub struct {
	mu        sync.RWMutex
	subs      map[uint64]*Subscription
	nextID    uint64
	published atomic.Uint64
	dropped   atomic.Uint64
}

// NewHub creates an empty Hub.
func NewHub() *Hub {
	return &Hub{subs: make(map[uint64]*Subscription)}
}

// Subscribe registers a new independent consumer and returns its subscription.
func (h *Hub) Subscribe() *Subscription {
	h.mu.Lock()
	defer h.mu.Unlock()

	h.nextID++
	s := &Subscription{
		ID: h.nextID,
		ch: make(chan ResultItem, subscriptionBufferSize),
	}
	h.subs[s.ID] = s
	return s
}

// Unsubscribe removes a subscription. It is safe to call with nil or twice.
func (h *Hub) Unsubscribe(s *Subscription) {
	if s == nil {
		return
	}
	h.mu.Lock()
	delete(h.subs, s.ID)
	h.mu.Unlock()
}

// SubscriberCount returns the number of currently registered subscribers.
func (h *Hub) SubscriberCount() int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return len(h.subs)
}

// Publish delivers one item to every subscriber. Enqueue is non-blocking: if a
// subscriber's buffer is full (a stalled connection), only that subscriber
// loses the item; producers and all other subscribers are unaffected.
func (h *Hub) Publish(item ResultItem) {
	h.published.Add(1)

	h.mu.RLock()
	subs := make([]*Subscription, 0, len(h.subs))
	for _, s := range h.subs {
		subs = append(subs, s)
	}
	h.mu.RUnlock()

	for _, s := range subs {
		select {
		case s.ch <- item:
		default:
			h.dropped.Add(1)
		}
	}
}

// PublishedCount returns the total number of items handed to the hub.
func (h *Hub) PublishedCount() uint64 { return h.published.Load() }

// DroppedCount returns the number of items dropped because a subscriber buffer
// was full.
func (h *Hub) DroppedCount() uint64 { return h.dropped.Load() }
