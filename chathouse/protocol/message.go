package protocol

import (
	"crypto/ed25519"
	"encoding/hex"
	"errors"
	"time"

	"github.com/fxamacker/cbor/v2"
	"lukechampine.com/blake3"
)

type Kind uint8

const (
	KindMsg   Kind = 1
	KindJoin  Kind = 2
	KindPart  Kind = 3
	KindNick  Kind = 4
	KindFeed  Kind = 5
	KindHello Kind = 6
	KindAck   Kind = 7
)

const (
	ProtoVersion uint8 = 1
	DefaultTTL   uint8 = 8
	MaxBodySize        = 8 * 1024
)

// Envelope is the wire message.
type Envelope struct {
	Ver    uint8  `cbor:"0,keyasint"`
	Kind   Kind   `cbor:"1,keyasint"`
	ID     []byte `cbor:"2,keyasint"`
	TS     uint64 `cbor:"3,keyasint"`
	Author []byte `cbor:"4,keyasint"`
	Body   []byte `cbor:"5,keyasint"`
	Sig    []byte `cbor:"6,keyasint"`
	TTL    uint8  `cbor:"7,keyasint"`
}

type MsgBody struct {
	Channel string `cbor:"0,keyasint"`
	Text    string `cbor:"1,keyasint"`
	ReplyTo []byte `cbor:"2,keyasint,omitempty"`
}

type JoinBody struct {
	Channel string `cbor:"0,keyasint"`
	Nick    string `cbor:"1,keyasint"`
}

type PartBody struct {
	Channel string `cbor:"0,keyasint"`
}

type NickBody struct {
	Nick string `cbor:"0,keyasint"`
}

type FeedBody struct {
	Source  string   `cbor:"0,keyasint"`
	Title   string   `cbor:"1,keyasint"`
	URL     string   `cbor:"2,keyasint"`
	Summary string   `cbor:"3,keyasint"`
	Tags    []string `cbor:"4,keyasint"`
}

type HelloBody struct {
	Nick     string   `cbor:"0,keyasint"`
	Channels []string `cbor:"1,keyasint"`
	Have     [][]byte `cbor:"2,keyasint"`
}

type AckBody struct {
	IDs [][]byte `cbor:"0,keyasint"`
}

// canonical digest input: everything except Sig.
type digestable struct {
	Ver    uint8  `cbor:"0,keyasint"`
	Kind   Kind   `cbor:"1,keyasint"`
	TS     uint64 `cbor:"3,keyasint"`
	Author []byte `cbor:"4,keyasint"`
	Body   []byte `cbor:"5,keyasint"`
	TTL    uint8  `cbor:"7,keyasint"`
}

func canonicalBytes(e *Envelope) ([]byte, error) {
	d := digestable{
		Ver: e.Ver, Kind: e.Kind, TS: e.TS,
		Author: e.Author, Body: e.Body, TTL: e.TTL,
	}
	return cbor.Marshal(d)
}

// ComputeID sets the ID field from the canonical digest.
func (e *Envelope) ComputeID() error {
	b, err := canonicalBytes(e)
	if err != nil {
		return err
	}
	h := blake3.Sum256(b)
	e.ID = h[:]
	return nil
}

// Sign populates Sig using the given private key.
func (e *Envelope) Sign(priv ed25519.PrivateKey) error {
	b, err := canonicalBytes(e)
	if err != nil {
		return err
	}
	e.Sig = ed25519.Sign(priv, b)
	return nil
}

// Verify checks the signature and recomputes the id.
func (e *Envelope) Verify() error {
	if len(e.Author) != ed25519.PublicKeySize {
		return errors.New("bad pubkey")
	}
	if len(e.Sig) != ed25519.SignatureSize {
		return errors.New("bad sig len")
	}
	b, err := canonicalBytes(e)
	if err != nil {
		return err
	}
	if !ed25519.Verify(ed25519.PublicKey(e.Author), b, e.Sig) {
		return errors.New("signature invalid")
	}
	h := blake3.Sum256(b)
	if string(h[:]) != string(e.ID) {
		return errors.New("id mismatch")
	}
	return nil
}

// IDHex returns a hex string form of the id.
func (e *Envelope) IDHex() string { return hex.EncodeToString(e.ID) }

// Encode/Decode the entire envelope.
func Encode(e *Envelope) ([]byte, error) { return cbor.Marshal(e) }
func Decode(b []byte) (*Envelope, error) {
	e := &Envelope{}
	if err := cbor.Unmarshal(b, e); err != nil {
		return nil, err
	}
	return e, nil
}

// NewEnvelope builds, hashes and signs a new envelope.
func NewEnvelope(kind Kind, priv ed25519.PrivateKey, pub ed25519.PublicKey, body any) (*Envelope, error) {
	bb, err := cbor.Marshal(body)
	if err != nil {
		return nil, err
	}
	if len(bb) > MaxBodySize {
		return nil, errors.New("body too large")
	}
	e := &Envelope{
		Ver: ProtoVersion, Kind: kind,
		TS: uint64(time.Now().UnixMilli()),
		Author: pub, Body: bb, TTL: DefaultTTL,
	}
	if err := e.ComputeID(); err != nil {
		return nil, err
	}
	if err := e.Sign(priv); err != nil {
		return nil, err
	}
	return e, nil
}
