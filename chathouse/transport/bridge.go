package transport

import (
	"context"
	"log"
	"sync"
)

// Bridge fans in/out across multiple transports, relaying frames received on
// one transport out to the others (cross-transport gossip).
type Bridge struct {
	transports []Transport
	in         chan Frame
	ctx        context.Context
	cancel     context.CancelFunc
	mu         sync.RWMutex
}

func NewBridge(ts ...Transport) *Bridge {
	return &Bridge{transports: ts, in: make(chan Frame, 1024)}
}

func (b *Bridge) Start(ctx context.Context) error {
	b.ctx, b.cancel = context.WithCancel(ctx)
	for _, t := range b.transports {
		if err := t.Start(b.ctx); err != nil {
			log.Printf("bridge: %s start: %v", t.Name(), err)
			continue
		}
		go b.fanIn(t)
	}
	return nil
}

func (b *Bridge) Stop() error {
	if b.cancel != nil {
		b.cancel()
	}
	for _, t := range b.transports {
		t.Stop()
	}
	return nil
}

func (b *Bridge) Incoming() <-chan Frame { return b.in }

// Broadcast forwards the payload to every transport.
func (b *Bridge) Broadcast(payload []byte, except string) {
	for _, t := range b.transports {
		if t.Name() == except {
			continue
		}
		if err := t.Broadcast(payload); err != nil {
			log.Printf("bridge: %s broadcast: %v", t.Name(), err)
		}
	}
}

// Peers returns the union of per-transport peers as "origin/addr" strings.
func (b *Bridge) Peers() []string {
	out := []string{}
	for _, t := range b.transports {
		for _, p := range t.Peers() {
			out = append(out, t.Name()+"/"+p)
		}
	}
	return out
}

func (b *Bridge) fanIn(t Transport) {
	for {
		select {
		case <-b.ctx.Done():
			return
		case f, ok := <-t.Incoming():
			if !ok {
				return
			}
			select {
			case b.in <- f:
			default:
			}
		}
	}
}
