package gui

import (
	"context"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/bnreplah/bitchat/chathouse/cli"
)

//go:embed index.html
var staticFS embed.FS

// Server exposes a local HTTP + SSE GUI for a running Node.
type Server struct {
	node   *cli.Node
	srv    *http.Server
	mu     sync.Mutex
	addr   string
}

// New returns a GUI server bound to the given node.
func New(node *cli.Node) *Server { return &Server{node: node} }

// Start launches the HTTP server on addr (e.g. "127.0.0.1:8080") in a goroutine.
func (s *Server) Start(addr string) error {
	mux := http.NewServeMux()
	mux.HandleFunc("/", s.handleIndex)
	mux.HandleFunc("/events", s.handleSSE)
	mux.HandleFunc("/api/state", s.handleState)
	mux.HandleFunc("/api/send", s.jsonPost(s.handleSend))
	mux.HandleFunc("/api/join", s.jsonPost(s.handleJoin))
	mux.HandleFunc("/api/part", s.jsonPost(s.handlePart))
	mux.HandleFunc("/api/nick", s.jsonPost(s.handleNick))
	mux.HandleFunc("/api/dm", s.jsonPost(s.handleDM))
	mux.HandleFunc("/api/peers", s.handlePeers)
	mux.HandleFunc("/api/who", s.handleWho)
	mux.HandleFunc("/api/history", s.handleHistory)

	s.mu.Lock()
	s.addr = addr
	s.srv = &http.Server{
		Addr:              addr,
		Handler:           localhostOnly(mux),
		ReadHeaderTimeout: 10 * time.Second,
	}
	s.mu.Unlock()

	go func() {
		log.Printf("gui: listening on http://%s", addr)
		if err := s.srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf("gui: serve: %v", err)
		}
	}()
	return nil
}

// Stop shuts the server down.
func (s *Server) Stop() error {
	s.mu.Lock()
	srv := s.srv
	s.mu.Unlock()
	if srv == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	return srv.Shutdown(ctx)
}

// localhostOnly rejects non-loopback callers. The GUI is unauthenticated, so
// it must never be exposed beyond the local host.
func localhostOnly(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		host := r.RemoteAddr
		if i := lastColon(host); i >= 0 {
			host = host[:i]
		}
		if host != "127.0.0.1" && host != "::1" && host != "localhost" && host != "[::1]" {
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}
		h.ServeHTTP(w, r)
	})
}

func lastColon(s string) int {
	for i := len(s) - 1; i >= 0; i-- {
		if s[i] == ':' {
			return i
		}
	}
	return -1
}

func (s *Server) handleIndex(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" {
		http.NotFound(w, r)
		return
	}
	b, err := staticFS.ReadFile("index.html")
	if err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	_, _ = w.Write(b)
}

func (s *Server) handleSSE(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")

	sub := s.node.SubscribeEvents()
	defer s.node.UnsubscribeEvents(sub)

	// Initial hello comment to open the stream.
	fmt.Fprintf(w, ": hello\n\n")
	flusher.Flush()

	ping := time.NewTicker(20 * time.Second)
	defer ping.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case e, ok := <-sub:
			if !ok {
				return
			}
			b, err := json.Marshal(e)
			if err != nil {
				continue
			}
			fmt.Fprintf(w, "data: %s\n\n", b)
			flusher.Flush()
		case <-ping.C:
			fmt.Fprintf(w, ": ping\n\n")
			flusher.Flush()
		}
	}
}

// jsonPost wraps a handler to enforce POST + JSON decode.
func (s *Server) jsonPost(fn func(http.ResponseWriter, *http.Request)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		if r.ContentLength > 1<<20 {
			http.Error(w, "body too large", http.StatusRequestEntityTooLarge)
			return
		}
		fn(w, r)
	}
}

func (s *Server) handleState(w http.ResponseWriter, r *http.Request) {
	resp := map[string]any{
		"nick":        s.node.Nick(),
		"fingerprint": s.node.Fingerprint(),
		"channel":     s.node.CurrentChannel(),
		"channels":    s.node.Channels(),
	}
	writeJSON(w, resp)
}

func (s *Server) handleSend(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Channel string `json:"channel"`
		Text    string `json:"text"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	if req.Channel != "" && req.Channel != s.node.CurrentChannel() {
		if err := s.node.SetChannel(req.Channel); err != nil {
			http.Error(w, err.Error(), 400)
			return
		}
	}
	if err := s.node.Say(req.Text); err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleJoin(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Channel string `json:"channel"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	if err := s.node.SetChannel(req.Channel); err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handlePart(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Channel string `json:"channel"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	if err := s.node.Part(req.Channel); err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleNick(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Nick string `json:"nick"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	if err := s.node.SetNick(req.Nick); err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleDM(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Target string `json:"target"`
		Text   string `json:"text"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	if err := s.node.DM(req.Target, req.Text); err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handlePeers(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, s.node.Peers())
}

func (s *Server) handleWho(w http.ResponseWriter, r *http.Request) {
	peers := s.node.TrustedPeers()
	out := make([]map[string]any, 0, len(peers))
	for _, p := range peers {
		out = append(out, map[string]any{
			"pubkey":    fmt.Sprintf("%x", p.Pubkey),
			"nick":      p.Nick,
			"score":     p.Score,
			"last_seen": p.LastSeen.Unix(),
		})
	}
	writeJSON(w, out)
}

func (s *Server) handleHistory(w http.ResponseWriter, r *http.Request) {
	ch := r.URL.Query().Get("channel")
	if ch == "" {
		ch = s.node.CurrentChannel()
	}
	n := 50
	if s := r.URL.Query().Get("n"); s != "" {
		if v, err := strconv.Atoi(s); err == nil && v > 0 && v <= 500 {
			n = v
		}
	}
	recs, err := s.node.History(ch, n)
	if err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	out := make([]map[string]any, 0, len(recs))
	for _, r := range recs {
		out = append(out, map[string]any{
			"ts":      r.TS,
			"author":  fmt.Sprintf("%x", r.Author),
			"channel": r.Channel,
			"kind":    r.Kind,
		})
	}
	writeJSON(w, out)
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}
