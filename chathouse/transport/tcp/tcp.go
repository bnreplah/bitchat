package tcp

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"sync"
	"time"

	"github.com/bnreplah/bitchat/chathouse/transport"
	"github.com/grandcat/zeroconf"
)

const (
	serviceType = "_chathouse._tcp"
	domain      = "local."
)

// TCPTransport is a length-prefixed TCP transport with mDNS discovery.
type TCPTransport struct {
	name    string
	port    int
	listen  net.Listener
	in      chan transport.Frame
	mu      sync.RWMutex
	conns   map[string]net.Conn
	ctx     context.Context
	cancel  context.CancelFunc
	server  *zeroconf.Server
	boot    []string // manual bootstrap addresses
}

// New creates a TCP transport listening on port.
func New(instanceName string, port int, bootstrap []string) *TCPTransport {
	return &TCPTransport{
		name:  instanceName,
		port:  port,
		in:    make(chan transport.Frame, 512),
		conns: make(map[string]net.Conn),
		boot:  bootstrap,
	}
}

func (t *TCPTransport) Name() string { return "tcp" }

func (t *TCPTransport) Start(ctx context.Context) error {
	t.ctx, t.cancel = context.WithCancel(ctx)
	ln, err := net.Listen("tcp", fmt.Sprintf(":%d", t.port))
	if err != nil {
		return err
	}
	t.listen = ln

	// mDNS advertise
	srv, err := zeroconf.Register(t.name, serviceType, domain, t.port, []string{"ch=chathouse"}, nil)
	if err != nil {
		log.Printf("mdns register: %v", err)
	} else {
		t.server = srv
	}

	go t.acceptLoop()
	go t.discoverLoop()
	go t.bootstrapLoop()
	return nil
}

func (t *TCPTransport) Stop() error {
	if t.cancel != nil {
		t.cancel()
	}
	if t.server != nil {
		t.server.Shutdown()
	}
	if t.listen != nil {
		t.listen.Close()
	}
	t.mu.Lock()
	for _, c := range t.conns {
		c.Close()
	}
	t.mu.Unlock()
	return nil
}

func (t *TCPTransport) Incoming() <-chan transport.Frame { return t.in }

func (t *TCPTransport) Peers() []string {
	t.mu.RLock()
	defer t.mu.RUnlock()
	out := make([]string, 0, len(t.conns))
	for k := range t.conns {
		out = append(out, k)
	}
	return out
}

func (t *TCPTransport) Broadcast(payload []byte) error {
	if len(payload) > 1<<20 {
		return errors.New("payload too large")
	}
	t.mu.RLock()
	defer t.mu.RUnlock()
	for addr, c := range t.conns {
		if err := writeFrame(c, payload); err != nil {
			log.Printf("tcp write %s: %v", addr, err)
		}
	}
	return nil
}

func (t *TCPTransport) acceptLoop() {
	for {
		c, err := t.listen.Accept()
		if err != nil {
			select {
			case <-t.ctx.Done():
				return
			default:
				log.Printf("accept: %v", err)
				time.Sleep(300 * time.Millisecond)
				continue
			}
		}
		go t.handle(c, c.RemoteAddr().String())
	}
}

func (t *TCPTransport) addConn(addr string, c net.Conn) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if _, ok := t.conns[addr]; ok {
		return false
	}
	t.conns[addr] = c
	return true
}

func (t *TCPTransport) removeConn(addr string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if c, ok := t.conns[addr]; ok {
		c.Close()
		delete(t.conns, addr)
	}
}

func (t *TCPTransport) handle(c net.Conn, addr string) {
	if !t.addConn(addr, c) {
		c.Close()
		return
	}
	defer t.removeConn(addr)
	for {
		buf, err := readFrame(c)
		if err != nil {
			if err != io.EOF {
				log.Printf("tcp read %s: %v", addr, err)
			}
			return
		}
		select {
		case t.in <- transport.Frame{Data: buf, From: addr, Origin: "tcp"}:
		default:
			// drop if consumer too slow
		}
	}
}

func (t *TCPTransport) connect(addr string) {
	t.mu.RLock()
	_, exists := t.conns[addr]
	t.mu.RUnlock()
	if exists {
		return
	}
	c, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		return
	}
	go t.handle(c, addr)
}

func (t *TCPTransport) bootstrapLoop() {
	tick := time.NewTicker(15 * time.Second)
	defer tick.Stop()
	for {
		for _, a := range t.boot {
			t.connect(a)
		}
		select {
		case <-t.ctx.Done():
			return
		case <-tick.C:
		}
	}
}

func (t *TCPTransport) discoverLoop() {
	for {
		select {
		case <-t.ctx.Done():
			return
		default:
		}
		resolver, err := zeroconf.NewResolver(nil)
		if err != nil {
			time.Sleep(5 * time.Second)
			continue
		}
		entries := make(chan *zeroconf.ServiceEntry, 8)
		rctx, cancel := context.WithTimeout(t.ctx, 10*time.Second)
		go func(es <-chan *zeroconf.ServiceEntry) {
			for e := range es {
				if e == nil || e.Instance == t.name {
					continue
				}
				var addr string
				if len(e.AddrIPv4) > 0 {
					addr = fmt.Sprintf("%s:%d", e.AddrIPv4[0].String(), e.Port)
				} else if len(e.AddrIPv6) > 0 {
					addr = fmt.Sprintf("[%s]:%d", e.AddrIPv6[0].String(), e.Port)
				} else {
					continue
				}
				t.connect(addr)
			}
		}(entries)
		_ = resolver.Browse(rctx, serviceType, domain, entries)
		<-rctx.Done()
		cancel()
		time.Sleep(5 * time.Second)
	}
}

// Length-prefixed framing (u32 BE length).
func writeFrame(w io.Writer, data []byte) error {
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], uint32(len(data)))
	if _, err := w.Write(hdr[:]); err != nil {
		return err
	}
	_, err := w.Write(data)
	return err
}

func readFrame(r io.Reader) ([]byte, error) {
	var hdr [4]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return nil, err
	}
	n := binary.BigEndian.Uint32(hdr[:])
	if n > 1<<20 {
		return nil, errors.New("frame too large")
	}
	buf := make([]byte, n)
	if _, err := io.ReadFull(r, buf); err != nil {
		return nil, err
	}
	return buf, nil
}
