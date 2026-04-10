package cli

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/fxamacker/cbor/v2"

	"github.com/bnreplah/bitchat/chathouse/config"
	"github.com/bnreplah/bitchat/chathouse/feeds"
	"github.com/bnreplah/bitchat/chathouse/identity"
	"github.com/bnreplah/bitchat/chathouse/protocol"
	"github.com/bnreplah/bitchat/chathouse/storage"
	"github.com/bnreplah/bitchat/chathouse/transport"
	bletr "github.com/bnreplah/bitchat/chathouse/transport/ble"
	tcptr "github.com/bnreplah/bitchat/chathouse/transport/tcp"
	udptr "github.com/bnreplah/bitchat/chathouse/transport/udp"
)

const (
	replayWindow   = 10 * time.Minute
	seenCacheSize  = 8192
	seenTTL        = 24 * time.Hour
	rateWindow     = 10 * time.Second
	rateMax        = 50
	dtnFlushPeriod = 15 * time.Second
	helloPeriod    = 30 * time.Second
)

// Node is the top-level chathouse engine.
type Node struct {
	cfg     config.Config
	id      *identity.Identity
	store   *storage.Store
	trust   *identity.TrustStore
	seen    *protocol.SeenCache
	bridge  *transport.Bridge
	feedIn  *feeds.Ingestor
	nick    string
	channel string

	mu       sync.RWMutex
	channels map[string]bool
	rate     map[string][]time.Time // author hex -> recent msg times

	bus    *Bus
	ctx    context.Context
	cancel context.CancelFunc
}

// NewNode wires up an engine from config.
func NewNode(cfg config.Config) (*Node, error) {
	var id *identity.Identity
	var err error
	if cfg.Ephemeral {
		id, err = identity.GenerateEphemeral()
	} else {
		id, err = identity.LoadOrCreate(cfg.DataDir)
	}
	if err != nil {
		return nil, err
	}

	store, err := storage.Open(cfg.DataDir + "/chathouse.db")
	if err != nil {
		return nil, err
	}

	// Build transports
	tcp := tcptr.New(cfg.Nick+"-"+id.Fingerprint(), cfg.TCPPort, cfg.Bootstrap)
	udp := udptr.New(cfg.UDPPort)
	ts := []transport.Transport{tcp, udp}
	if cfg.EnableBLE {
		ble := bletr.New(nil) // onSend is nil -> stub retries
		ts = append(ts, ble)
	}
	bridge := transport.NewBridge(ts...)

	n := &Node{
		cfg:      cfg,
		id:       id,
		store:    store,
		trust:    identity.NewTrustStore(),
		seen:     protocol.NewSeenCache(seenCacheSize, seenTTL),
		bridge:   bridge,
		nick:     cfg.Nick,
		channels: make(map[string]bool),
		rate:     make(map[string][]time.Time),
		bus:      NewBus(),
	}

	// Optional feeds.
	if cfg.Feeds {
		period := time.Duration(cfg.FeedPeriodSec) * time.Second
		if period <= 0 {
			period = 15 * time.Minute
		}
		n.feedIn = feeds.NewIngestor(period, feeds.DefaultSources()...)
	}

	for _, c := range cfg.Channels {
		n.channels[c] = true
		_ = store.SaveChannel(c)
	}
	if len(cfg.Channels) > 0 {
		n.channel = cfg.Channels[0]
	}
	return n, nil
}

// Start boots transports, feeds, and background loops.
func (n *Node) Start(ctx context.Context) error {
	n.ctx, n.cancel = context.WithCancel(ctx)
	if err := n.bridge.Start(n.ctx); err != nil {
		return err
	}
	go n.receiveLoop()
	go n.helloLoop()
	go n.dtnLoop()
	if n.feedIn != nil {
		go n.feedIn.Run(n.ctx)
		go n.feedForwardLoop()
	}
	// Announce presence.
	for c := range n.channels {
		_ = n.sendJoin(c)
	}
	return nil
}

func (n *Node) Stop() {
	if n.cancel != nil {
		n.cancel()
	}
	_ = n.bridge.Stop()
	_ = n.store.Close()
}

// Events returns a channel of pre-formatted log lines for REPL-style consumers.
// Each call creates an independent subscription backed by the internal Bus.
func (n *Node) Events() <-chan string {
	sub := n.bus.Subscribe()
	out := make(chan string, 128)
	go func() {
		defer close(out)
		for e := range sub {
			s := formatEvent(e)
			if s == "" {
				continue
			}
			select {
			case out <- s:
			default:
			}
		}
	}()
	return out
}

// SubscribeEvents returns a structured Event channel for programmatic (GUI) consumers.
func (n *Node) SubscribeEvents() chan Event { return n.bus.Subscribe() }

// UnsubscribeEvents releases a subscription returned by SubscribeEvents.
func (n *Node) UnsubscribeEvents(ch chan Event) { n.bus.Unsubscribe(ch) }

// Nick returns the current nickname.
func (n *Node) Nick() string { return n.nick }

// Channels returns the list of joined channels.
func (n *Node) Channels() []string {
	n.mu.RLock()
	defer n.mu.RUnlock()
	out := make([]string, 0, len(n.channels))
	for c := range n.channels {
		out = append(out, c)
	}
	return out
}

func formatEvent(e Event) string {
	switch e.Kind {
	case "msg":
		return fmt.Sprintf("[%s] <%s> %s", e.Channel, e.Nick, e.Text)
	case "join":
		return fmt.Sprintf("* %s joined %s", e.Nick, e.Channel)
	case "part":
		short := e.Author
		if len(short) > 8 {
			short = short[:8]
		}
		return fmt.Sprintf("* %s left %s", short, e.Channel)
	case "nick":
		short := e.Author
		if len(short) > 8 {
			short = short[:8]
		}
		return fmt.Sprintf("* %s is now known as %s", short, e.Nick)
	case "feed":
		return fmt.Sprintf("[feeds] (%s) %s — %s", e.Source, e.Text, e.URL)
	case "info":
		return e.Text
	}
	return ""
}

// Fingerprint returns the node's short id.
func (n *Node) Fingerprint() string { return n.id.Fingerprint() }

// CurrentChannel returns current active channel.
func (n *Node) CurrentChannel() string { return n.channel }

// SetChannel switches active channel, joining if needed.
func (n *Node) SetChannel(c string) error {
	if !protocol.ValidChannel(c) {
		return errors.New("invalid channel")
	}
	n.mu.Lock()
	n.channels[c] = true
	n.mu.Unlock()
	_ = n.store.SaveChannel(c)
	n.channel = c
	return n.sendJoin(c)
}

// Part a channel.
func (n *Node) Part(c string) error {
	n.mu.Lock()
	delete(n.channels, c)
	n.mu.Unlock()
	env, err := protocol.NewEnvelope(protocol.KindPart, n.id.Priv, n.id.Pub, protocol.PartBody{Channel: c})
	if err != nil {
		return err
	}
	return n.publish(env)
}

// SetNick announces nick change.
func (n *Node) SetNick(nick string) error {
	n.nick = nick
	env, err := protocol.NewEnvelope(protocol.KindNick, n.id.Priv, n.id.Pub, protocol.NickBody{Nick: nick})
	if err != nil {
		return err
	}
	n.trust.UpdateNick(n.id.Pub, nick)
	return n.publish(env)
}

// Say sends a text message to the current channel.
func (n *Node) Say(text string) error {
	if n.channel == "" {
		return errors.New("no channel")
	}
	if len(text) == 0 || len(text) > 4096 {
		return errors.New("bad text length")
	}
	env, err := protocol.NewEnvelope(protocol.KindMsg, n.id.Priv, n.id.Pub, protocol.MsgBody{Channel: n.channel, Text: text})
	if err != nil {
		return err
	}
	return n.publish(env)
}

// DM sends a direct message keyed on target pubkey hex.
func (n *Node) DM(targetHex, text string) error {
	env, err := protocol.NewEnvelope(protocol.KindMsg, n.id.Priv, n.id.Pub, protocol.MsgBody{Channel: "@" + targetHex, Text: text})
	if err != nil {
		return err
	}
	return n.publish(env)
}

// Peers returns bridge peers.
func (n *Node) Peers() []string { return n.bridge.Peers() }

// TrustedPeers returns authors we've seen sign messages.
func (n *Node) TrustedPeers() []*identity.Peer { return n.trust.List() }

// History returns persisted messages for a channel.
func (n *Node) History(channel string, n2 int) ([]storage.Record, error) {
	return n.store.ChannelHistory(channel, n2)
}

func (n *Node) sendJoin(channel string) error {
	env, err := protocol.NewEnvelope(protocol.KindJoin, n.id.Priv, n.id.Pub, protocol.JoinBody{Channel: channel, Nick: n.nick})
	if err != nil {
		return err
	}
	return n.publish(env)
}

// publish encodes, stores locally, and broadcasts.
func (n *Node) publish(env *protocol.Envelope) error {
	raw, err := protocol.Encode(env)
	if err != nil {
		return err
	}
	n.seen.Add(env.ID)
	n.trust.Reward(env.Author, 1)
	n.storeLocal(env, raw)
	n.bridge.Broadcast(raw, "")
	// DTN: queue if no live peers
	if len(n.bridge.Peers()) == 0 {
		_ = n.store.DTNEnqueue(env.ID, raw)
	}
	return nil
}

func (n *Node) storeLocal(env *protocol.Envelope, raw []byte) {
	channel := ""
	if env.Kind == protocol.KindMsg {
		var mb protocol.MsgBody
		if err := cbor.Unmarshal(env.Body, &mb); err == nil {
			channel = mb.Channel
		}
	}
	_, _ = n.store.Append(storage.Record{
		ID:      env.ID,
		TS:      int64(env.TS),
		Author:  env.Author,
		Kind:    int(env.Kind),
		Channel: channel,
		Payload: env.Body,
		Raw:     raw,
	})
}

// receiveLoop consumes bridge frames and applies gossip logic.
func (n *Node) receiveLoop() {
	for {
		select {
		case <-n.ctx.Done():
			return
		case f := <-n.bridge.Incoming():
			n.handleFrame(f)
		}
	}
}

func (n *Node) handleFrame(f transport.Frame) {
	env, err := protocol.Decode(f.Data)
	if err != nil {
		return
	}
	// Replay window check.
	skew := time.Since(time.UnixMilli(int64(env.TS)))
	if skew > replayWindow || skew < -replayWindow {
		n.trust.Penalize(env.Author, 1)
		return
	}
	if n.trust.IsBanned(env.Author) {
		return
	}
	if err := env.Verify(); err != nil {
		n.trust.Penalize(env.Author, 5)
		return
	}
	if !n.seen.Add(env.ID) {
		return // duplicate
	}
	if !n.rateAllow(env.Author) {
		n.trust.Penalize(env.Author, 1)
		return
	}
	n.trust.Reward(env.Author, 1)
	n.storeLocal(env, f.Data)
	n.applyAndDisplay(env)

	// Relay with ttl decrement.
	if env.TTL > 0 {
		env.TTL--
		// resign the TTL mutation would break the signature — instead
		// embed TTL into digest (already is). We don't decrement in the
		// verified payload; we simply rebroadcast the original bytes
		// subject to a local hop counter. For PoC: rebroadcast original.
		n.bridge.Broadcast(f.Data, f.Origin)
	}
}

func (n *Node) applyAndDisplay(env *protocol.Envelope) {
	authorHex := hex.EncodeToString(env.Author)
	short := authorHex
	if len(short) > 8 {
		short = short[:8]
	}
	ts := int64(env.TS)
	switch env.Kind {
	case protocol.KindMsg:
		var mb protocol.MsgBody
		if err := cbor.Unmarshal(env.Body, &mb); err == nil {
			nick := short
			for _, p := range n.trust.List() {
				if hex.EncodeToString(p.Pubkey) == authorHex && p.Nick != "" {
					nick = p.Nick
					break
				}
			}
			n.bus.Publish(Event{Kind: "msg", Channel: mb.Channel, Nick: nick, Author: authorHex, Text: mb.Text, TS: ts})
		}
	case protocol.KindJoin:
		var jb protocol.JoinBody
		if err := cbor.Unmarshal(env.Body, &jb); err == nil {
			n.trust.UpdateNick(env.Author, jb.Nick)
			n.bus.Publish(Event{Kind: "join", Channel: jb.Channel, Nick: jb.Nick, Author: authorHex, TS: ts})
		}
	case protocol.KindPart:
		var pb protocol.PartBody
		if err := cbor.Unmarshal(env.Body, &pb); err == nil {
			n.bus.Publish(Event{Kind: "part", Channel: pb.Channel, Author: authorHex, TS: ts})
		}
	case protocol.KindNick:
		var nb protocol.NickBody
		if err := cbor.Unmarshal(env.Body, &nb); err == nil {
			n.trust.UpdateNick(env.Author, nb.Nick)
			n.bus.Publish(Event{Kind: "nick", Nick: nb.Nick, Author: authorHex, TS: ts})
		}
	case protocol.KindFeed:
		var fb protocol.FeedBody
		if err := cbor.Unmarshal(env.Body, &fb); err == nil {
			n.bus.Publish(Event{Kind: "feed", Source: fb.Source, Text: fb.Title, URL: fb.URL, Summary: fb.Summary, TS: ts})
		}
	case protocol.KindHello:
		// no-op for PoC (anti-entropy pulls omitted for brevity)
	}
}

func (n *Node) rateAllow(author []byte) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	k := hex.EncodeToString(author)
	now := time.Now()
	cutoff := now.Add(-rateWindow)
	arr := n.rate[k]
	kept := arr[:0]
	for _, t := range arr {
		if t.After(cutoff) {
			kept = append(kept, t)
		}
	}
	kept = append(kept, now)
	n.rate[k] = kept
	return len(kept) <= rateMax
}

func (n *Node) helloLoop() {
	t := time.NewTicker(helloPeriod)
	defer t.Stop()
	for {
		select {
		case <-n.ctx.Done():
			return
		case <-t.C:
			recent, _ := n.store.RecentIDs(64)
			chans := make([]string, 0)
			n.mu.RLock()
			for c := range n.channels {
				chans = append(chans, c)
			}
			n.mu.RUnlock()
			env, err := protocol.NewEnvelope(protocol.KindHello, n.id.Priv, n.id.Pub,
				protocol.HelloBody{Nick: n.nick, Channels: chans, Have: recent})
			if err != nil {
				log.Printf("hello: %v", err)
				continue
			}
			_ = n.publish(env)
		}
	}
}

func (n *Node) dtnLoop() {
	t := time.NewTicker(dtnFlushPeriod)
	defer t.Stop()
	for {
		select {
		case <-n.ctx.Done():
			return
		case <-t.C:
			if len(n.bridge.Peers()) == 0 {
				continue
			}
			msgs, err := n.store.DTNDequeue(32)
			if err != nil {
				continue
			}
			for _, raw := range msgs {
				n.bridge.Broadcast(raw, "")
				if env, err := protocol.Decode(raw); err == nil {
					_ = n.store.DTNAck(env.ID)
				}
			}
		}
	}
}

func (n *Node) feedForwardLoop() {
	for {
		select {
		case <-n.ctx.Done():
			return
		case item, ok := <-n.feedIn.Items():
			if !ok {
				return
			}
			body := protocol.FeedBody{
				Source: item.Source, Title: item.Title, URL: item.URL,
				Summary: item.Summary, Tags: item.Tags,
			}
			env, err := protocol.NewEnvelope(protocol.KindFeed, n.id.Priv, n.id.Pub, body)
			if err != nil {
				continue
			}
			_ = n.publish(env)
		}
	}
}
