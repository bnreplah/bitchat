package ble

import (
	"context"
	"log"
	"sync"
	"time"

	"github.com/bnreplah/bitchat/chathouse/transport"
)

// BLETransport is a PoC stub that satisfies transport.Transport. A production
// build wires this to a real BLE stack (e.g. tinygo.org/x/bluetooth or
// github.com/go-ble/ble). It models intermittent connectivity with a retry
// queue so the upper layers can be exercised without hardware.
//
// Fragmentation note: real BLE MTU ~244B; upper layers should keep envelopes
// small or split across multiple notifications (this stub skips frag).
type BLETransport struct {
	in       chan transport.Frame
	out      chan []byte
	retry    chan []byte
	ctx      context.Context
	cancel   context.CancelFunc
	mu       sync.RWMutex
	peers    map[string]time.Time
	linkUp   bool
	onSend   func([]byte) error
}

// New returns a stub. onSend may be nil; if set, it's invoked for outgoing
// frames and can return a transport error to queue for retry.
func New(onSend func([]byte) error) *BLETransport {
	return &BLETransport{
		in:     make(chan transport.Frame, 256),
		out:    make(chan []byte, 256),
		retry:  make(chan []byte, 256),
		peers:  make(map[string]time.Time),
		onSend: onSend,
	}
}

func (b *BLETransport) Name() string { return "ble" }

func (b *BLETransport) Start(ctx context.Context) error {
	b.ctx, b.cancel = context.WithCancel(ctx)
	b.linkUp = true
	go b.sendLoop()
	go b.retryLoop()
	log.Printf("ble: started (stub)")
	return nil
}

func (b *BLETransport) Stop() error {
	if b.cancel != nil {
		b.cancel()
	}
	return nil
}

func (b *BLETransport) Incoming() <-chan transport.Frame { return b.in }

func (b *BLETransport) Peers() []string {
	b.mu.RLock()
	defer b.mu.RUnlock()
	out := make([]string, 0, len(b.peers))
	for k := range b.peers {
		out = append(out, k)
	}
	return out
}

func (b *BLETransport) Broadcast(payload []byte) error {
	select {
	case b.out <- payload:
	case <-b.ctx.Done():
	}
	return nil
}

// InjectPeer records a discovered BLE peer (used by real backend).
func (b *BLETransport) InjectPeer(id string) {
	b.mu.Lock()
	b.peers[id] = time.Now()
	b.mu.Unlock()
}

// InjectFrame lets a backend deliver a received payload upward.
func (b *BLETransport) InjectFrame(data []byte, from string) {
	select {
	case b.in <- transport.Frame{Data: data, From: from, Origin: "ble"}:
	default:
	}
}

// SetLink toggles simulated BLE connectivity.
func (b *BLETransport) SetLink(up bool) {
	b.mu.Lock()
	b.linkUp = up
	b.mu.Unlock()
}

func (b *BLETransport) sendLoop() {
	for {
		select {
		case <-b.ctx.Done():
			return
		case p := <-b.out:
			b.mu.RLock()
			up := b.linkUp
			b.mu.RUnlock()
			if !up || b.onSend == nil {
				select {
				case b.retry <- p:
				default:
				}
				continue
			}
			if err := b.onSend(p); err != nil {
				select {
				case b.retry <- p:
				default:
				}
			}
		}
	}
}

func (b *BLETransport) retryLoop() {
	t := time.NewTicker(5 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-b.ctx.Done():
			return
		case <-t.C:
			b.mu.RLock()
			up := b.linkUp
			b.mu.RUnlock()
			if !up {
				continue
			}
			// Drain retry queue back to out.
		drain:
			for {
				select {
				case p := <-b.retry:
					select {
					case b.out <- p:
					default:
						break drain
					}
				default:
					break drain
				}
			}
		}
	}
}
