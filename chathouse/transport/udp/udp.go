package udp

import (
	"context"
	"errors"
	"log"
	"net"
	"sync"

	"github.com/bnreplah/bitchat/chathouse/transport"
)

// UDPTransport uses local broadcast for peer-less datagram gossip.
type UDPTransport struct {
	port   int
	conn   *net.UDPConn
	in     chan transport.Frame
	ctx    context.Context
	cancel context.CancelFunc
	mu     sync.RWMutex
	seen   map[string]struct{}
}

func New(port int) *UDPTransport {
	return &UDPTransport{port: port, in: make(chan transport.Frame, 512), seen: make(map[string]struct{})}
}

func (u *UDPTransport) Name() string { return "udp" }

func (u *UDPTransport) Start(ctx context.Context) error {
	u.ctx, u.cancel = context.WithCancel(ctx)
	addr := &net.UDPAddr{IP: net.IPv4zero, Port: u.port}
	c, err := net.ListenUDP("udp4", addr)
	if err != nil {
		return err
	}
	u.conn = c
	go u.readLoop()
	return nil
}

func (u *UDPTransport) Stop() error {
	if u.cancel != nil {
		u.cancel()
	}
	if u.conn != nil {
		u.conn.Close()
	}
	return nil
}

func (u *UDPTransport) Incoming() <-chan transport.Frame { return u.in }

func (u *UDPTransport) Peers() []string {
	u.mu.RLock()
	defer u.mu.RUnlock()
	out := make([]string, 0, len(u.seen))
	for k := range u.seen {
		out = append(out, k)
	}
	return out
}

func (u *UDPTransport) Broadcast(payload []byte) error {
	if len(payload) > 60*1024 {
		return errors.New("udp payload > 60KiB")
	}
	dst := &net.UDPAddr{IP: net.IPv4bcast, Port: u.port}
	_, err := u.conn.WriteToUDP(payload, dst)
	return err
}

func (u *UDPTransport) readLoop() {
	buf := make([]byte, 64*1024)
	for {
		n, addr, err := u.conn.ReadFromUDP(buf)
		if err != nil {
			select {
			case <-u.ctx.Done():
				return
			default:
				log.Printf("udp read: %v", err)
				return
			}
		}
		data := make([]byte, n)
		copy(data, buf[:n])
		u.mu.Lock()
		u.seen[addr.String()] = struct{}{}
		u.mu.Unlock()
		select {
		case u.in <- transport.Frame{Data: data, From: addr.String(), Origin: "udp"}:
		default:
		}
	}
}
