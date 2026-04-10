package cli

import "sync"

// Event is a structured user-facing event published by the node.
type Event struct {
	Kind    string `json:"kind"` // msg, join, part, nick, feed, info
	Channel string `json:"channel,omitempty"`
	Nick    string `json:"nick,omitempty"`
	Author  string `json:"author,omitempty"` // pubkey hex
	Text    string `json:"text,omitempty"`
	URL     string `json:"url,omitempty"`
	Source  string `json:"source,omitempty"`
	Summary string `json:"summary,omitempty"`
	TS      int64  `json:"ts"`
}

// Bus is a concurrent multi-subscriber event broadcaster.
type Bus struct {
	mu   sync.RWMutex
	subs map[chan Event]struct{}
}

func NewBus() *Bus { return &Bus{subs: make(map[chan Event]struct{})} }

// Subscribe returns a new buffered channel that will receive future events.
func (b *Bus) Subscribe() chan Event {
	ch := make(chan Event, 256)
	b.mu.Lock()
	b.subs[ch] = struct{}{}
	b.mu.Unlock()
	return ch
}

// Unsubscribe removes a channel and closes it.
func (b *Bus) Unsubscribe(ch chan Event) {
	b.mu.Lock()
	if _, ok := b.subs[ch]; ok {
		delete(b.subs, ch)
		close(ch)
	}
	b.mu.Unlock()
}

// Publish fans an event out to all subscribers (non-blocking per subscriber).
func (b *Bus) Publish(e Event) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	for ch := range b.subs {
		select {
		case ch <- e:
		default:
		}
	}
}
