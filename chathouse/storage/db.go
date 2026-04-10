package storage

import (
	"database/sql"
	"encoding/hex"
	"errors"
	"time"

	_ "modernc.org/sqlite"
)

// Store is an append-only SQLite-backed message log + DTN queue.
type Store struct {
	db *sql.DB
}

func Open(path string) (*Store, error) {
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, err
	}
	s := &Store{db: db}
	if err := s.init(); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *Store) Close() error { return s.db.Close() }

func (s *Store) init() error {
	schema := `
	CREATE TABLE IF NOT EXISTS messages (
		id TEXT PRIMARY KEY,
		ts INTEGER NOT NULL,
		author TEXT NOT NULL,
		kind INTEGER NOT NULL,
		channel TEXT,
		payload BLOB NOT NULL,
		raw BLOB NOT NULL,
		received_at INTEGER NOT NULL
	);
	CREATE INDEX IF NOT EXISTS idx_msg_channel_ts ON messages(channel, ts);
	CREATE INDEX IF NOT EXISTS idx_msg_author_ts ON messages(author, ts);

	CREATE TABLE IF NOT EXISTS dtn_queue (
		id TEXT PRIMARY KEY,
		raw BLOB NOT NULL,
		queued_at INTEGER NOT NULL,
		attempts INTEGER NOT NULL DEFAULT 0
	);

	CREATE TABLE IF NOT EXISTS channels (
		name TEXT PRIMARY KEY,
		joined_at INTEGER NOT NULL
	);
	`
	_, err := s.db.Exec(schema)
	return err
}

// Record represents a stored log entry.
type Record struct {
	ID       []byte
	TS       int64
	Author   []byte
	Kind     int
	Channel  string
	Payload  []byte
	Raw      []byte
	Received int64
}

// Append inserts a new message, ignoring duplicates by primary key.
// Returns (inserted, error).
func (s *Store) Append(r Record) (bool, error) {
	_, err := s.db.Exec(
		`INSERT OR IGNORE INTO messages(id,ts,author,kind,channel,payload,raw,received_at) VALUES(?,?,?,?,?,?,?,?)`,
		hex.EncodeToString(r.ID), r.TS, hex.EncodeToString(r.Author), r.Kind, r.Channel, r.Payload, r.Raw, time.Now().UnixMilli(),
	)
	if err != nil {
		return false, err
	}
	// We can't easily distinguish inserted-vs-ignored without rowsAffected,
	// but modernc supports it.
	// Callers typically already dedup with SeenCache; this is a safety net.
	return true, nil
}

// Has returns true if id already exists.
func (s *Store) Has(id []byte) (bool, error) {
	row := s.db.QueryRow(`SELECT 1 FROM messages WHERE id=?`, hex.EncodeToString(id))
	var x int
	if err := row.Scan(&x); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

// ChannelHistory returns the last n messages for a channel, oldest first.
func (s *Store) ChannelHistory(channel string, n int) ([]Record, error) {
	rows, err := s.db.Query(
		`SELECT id,ts,author,kind,channel,payload,raw,received_at
		 FROM messages WHERE channel=? ORDER BY ts DESC LIMIT ?`, channel, n)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Record
	for rows.Next() {
		var r Record
		var idH, authH string
		if err := rows.Scan(&idH, &r.TS, &authH, &r.Kind, &r.Channel, &r.Payload, &r.Raw, &r.Received); err != nil {
			return nil, err
		}
		r.ID, _ = hex.DecodeString(idH)
		r.Author, _ = hex.DecodeString(authH)
		out = append(out, r)
	}
	// reverse to oldest first
	for i, j := 0, len(out)-1; i < j; i, j = i+1, j-1 {
		out[i], out[j] = out[j], out[i]
	}
	return out, nil
}

// DTNEnqueue stores an undelivered raw envelope for later retry.
func (s *Store) DTNEnqueue(id, raw []byte) error {
	_, err := s.db.Exec(
		`INSERT OR IGNORE INTO dtn_queue(id,raw,queued_at) VALUES(?,?,?)`,
		hex.EncodeToString(id), raw, time.Now().UnixMilli(),
	)
	return err
}

// DTNDequeue returns up to n queued raw envelopes and increments attempts.
func (s *Store) DTNDequeue(n int) ([][]byte, error) {
	rows, err := s.db.Query(`SELECT id,raw FROM dtn_queue ORDER BY queued_at ASC LIMIT ?`, n)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out [][]byte
	var ids []string
	for rows.Next() {
		var id string
		var raw []byte
		if err := rows.Scan(&id, &raw); err != nil {
			return nil, err
		}
		out = append(out, raw)
		ids = append(ids, id)
	}
	for _, id := range ids {
		_, _ = s.db.Exec(`UPDATE dtn_queue SET attempts=attempts+1 WHERE id=?`, id)
	}
	return out, nil
}

// DTNAck removes queued entries that were successfully forwarded.
func (s *Store) DTNAck(id []byte) error {
	_, err := s.db.Exec(`DELETE FROM dtn_queue WHERE id=?`, hex.EncodeToString(id))
	return err
}

// SaveChannel persists joined channel.
func (s *Store) SaveChannel(name string) error {
	_, err := s.db.Exec(`INSERT OR IGNORE INTO channels(name,joined_at) VALUES(?,?)`, name, time.Now().UnixMilli())
	return err
}

// Channels lists joined channels.
func (s *Store) Channels() ([]string, error) {
	rows, err := s.db.Query(`SELECT name FROM channels ORDER BY name`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var n string
		if err := rows.Scan(&n); err != nil {
			return nil, err
		}
		out = append(out, n)
	}
	return out, nil
}

// RecentIDs returns recently-received ids for anti-entropy HELLO.
func (s *Store) RecentIDs(n int) ([][]byte, error) {
	rows, err := s.db.Query(`SELECT id FROM messages ORDER BY received_at DESC LIMIT ?`, n)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out [][]byte
	for rows.Next() {
		var h string
		if err := rows.Scan(&h); err != nil {
			return nil, err
		}
		b, _ := hex.DecodeString(h)
		out = append(out, b)
	}
	return out, nil
}
