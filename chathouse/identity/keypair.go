package identity

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
)

// Identity holds an Ed25519 keypair + optional ephemeral flag.
type Identity struct {
	Priv      ed25519.PrivateKey
	Pub       ed25519.PublicKey
	Ephemeral bool
}

// Generate creates a new random identity.
func Generate() (*Identity, error) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil, err
	}
	return &Identity{Priv: priv, Pub: pub}, nil
}

// GenerateEphemeral is Generate marked ephemeral (not persisted).
func GenerateEphemeral() (*Identity, error) {
	id, err := Generate()
	if err != nil {
		return nil, err
	}
	id.Ephemeral = true
	return id, nil
}

// LoadOrCreate loads a key from dir/identity.key or creates and saves one.
func LoadOrCreate(dir string) (*Identity, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	p := filepath.Join(dir, "identity.key")
	if b, err := os.ReadFile(p); err == nil {
		raw, err := hex.DecodeString(string(b))
		if err != nil {
			return nil, err
		}
		if len(raw) != ed25519.PrivateKeySize {
			return nil, errors.New("bad key len")
		}
		priv := ed25519.PrivateKey(raw)
		return &Identity{Priv: priv, Pub: priv.Public().(ed25519.PublicKey)}, nil
	}
	id, err := Generate()
	if err != nil {
		return nil, err
	}
	if err := os.WriteFile(p, []byte(hex.EncodeToString(id.Priv)), 0o600); err != nil {
		return nil, err
	}
	return id, nil
}

// Fingerprint returns a short hex form of the pubkey.
func (i *Identity) Fingerprint() string { return hex.EncodeToString(i.Pub)[:16] }
