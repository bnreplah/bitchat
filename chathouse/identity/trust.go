package identity

import (
	"encoding/hex"
	"sync"
	"time"
)

// TrustStore tracks per-peer trust score + activity.
type TrustStore struct {
	mu     sync.Mutex
	peers  map[string]*Peer
	banned map[string]time.Time
}

type Peer struct {
	Pubkey   []byte
	Score    int
	LastSeen time.Time
	Nick     string
}

func NewTrustStore() *TrustStore {
	return &TrustStore{peers: make(map[string]*Peer), banned: make(map[string]time.Time)}
}

func (t *TrustStore) keyOf(pk []byte) string { return hex.EncodeToString(pk) }

// Reward increases trust for good behavior (valid signed message).
func (t *TrustStore) Reward(pk []byte, delta int) {
	t.mu.Lock()
	defer t.mu.Unlock()
	k := t.keyOf(pk)
	p, ok := t.peers[k]
	if !ok {
		p = &Peer{Pubkey: pk}
		t.peers[k] = p
	}
	p.Score += delta
	if p.Score > 1000 {
		p.Score = 1000
	}
	p.LastSeen = time.Now()
}

// Penalize decreases trust for bad behavior.
func (t *TrustStore) Penalize(pk []byte, delta int) {
	t.mu.Lock()
	defer t.mu.Unlock()
	k := t.keyOf(pk)
	p, ok := t.peers[k]
	if !ok {
		p = &Peer{Pubkey: pk}
		t.peers[k] = p
	}
	p.Score -= delta
	if p.Score < -100 {
		t.banned[k] = time.Now().Add(1 * time.Hour)
	}
}

func (t *TrustStore) IsBanned(pk []byte) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	k := t.keyOf(pk)
	if until, ok := t.banned[k]; ok {
		if time.Now().Before(until) {
			return true
		}
		delete(t.banned, k)
	}
	return false
}

func (t *TrustStore) UpdateNick(pk []byte, nick string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	k := t.keyOf(pk)
	p, ok := t.peers[k]
	if !ok {
		p = &Peer{Pubkey: pk}
		t.peers[k] = p
	}
	p.Nick = nick
	p.LastSeen = time.Now()
}

func (t *TrustStore) List() []*Peer {
	t.mu.Lock()
	defer t.mu.Unlock()
	out := make([]*Peer, 0, len(t.peers))
	for _, p := range t.peers {
		out = append(out, p)
	}
	return out
}
