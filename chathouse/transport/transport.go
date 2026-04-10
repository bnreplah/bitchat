package transport

import "context"

// Frame is a raw wire payload with origin metadata.
type Frame struct {
	Data   []byte
	From   string // peer identifier (addr, ble mac, etc.)
	Origin string // which transport delivered it ("tcp","udp","ble")
}

// Transport is a pluggable wire bearer.
type Transport interface {
	Name() string
	Start(ctx context.Context) error
	Stop() error
	// Broadcast sends payload to all known peers on this transport.
	Broadcast(payload []byte) error
	// Incoming returns a read-only channel of received frames.
	Incoming() <-chan Frame
	// Peers returns current connected peers.
	Peers() []string
}
