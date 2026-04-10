package protocol

import (
	"container/list"
	"sync"
	"time"
)

// SeenCache is an LRU + TTL cache of message ids for deduplication.
type SeenCache struct {
	mu    sync.Mutex
	cap   int
	ttl   time.Duration
	index map[string]*list.Element
	ll    *list.List
}

type seenEntry struct {
	id string
	at time.Time
}

func NewSeenCache(cap int, ttl time.Duration) *SeenCache {
	return &SeenCache{cap: cap, ttl: ttl, index: make(map[string]*list.Element), ll: list.New()}
}

// Add returns true if the id is newly inserted (i.e. not seen before).
func (s *SeenCache) Add(id []byte) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	k := string(id)
	if el, ok := s.index[k]; ok {
		e := el.Value.(*seenEntry)
		if time.Since(e.at) < s.ttl {
			s.ll.MoveToFront(el)
			return false
		}
		s.ll.Remove(el)
		delete(s.index, k)
	}
	el := s.ll.PushFront(&seenEntry{id: k, at: time.Now()})
	s.index[k] = el
	if s.ll.Len() > s.cap {
		tail := s.ll.Back()
		if tail != nil {
			delete(s.index, tail.Value.(*seenEntry).id)
			s.ll.Remove(tail)
		}
	}
	return true
}

// RecentIDs returns up to n most-recent seen ids (for anti-entropy HELLO).
func (s *SeenCache) RecentIDs(n int) [][]byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([][]byte, 0, n)
	for el := s.ll.Front(); el != nil && len(out) < n; el = el.Next() {
		out = append(out, []byte(el.Value.(*seenEntry).id))
	}
	return out
}
