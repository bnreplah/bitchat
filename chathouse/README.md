# ChatHouse

Decentralized hybrid IRC-style P2P network for ethical cybersecurity
collaboration. Works over TCP/UDP today (mDNS + manual bootstrap) and exposes
a pluggable BLE transport for mesh-like offline messaging. Messages are
Ed25519-signed, content-addressed (BLAKE3), and persisted to SQLite with a
store-and-forward (DTN) queue.

## Features

- IRC-style channels, nicks, DMs (`#chan`, `@<pubkey-hex>`)
- Gossip propagation with LRU dedup + replay protection
- Ed25519 identity, optional ephemeral mode
- Pluggable transports (`tcp`, `udp`, `ble`) behind a single interface
- SQLite-backed message log + DTN queue for offline peers
- RSS / CVE / conference feed ingestion, broadcast over the mesh
- Per-author rate limiting + peer trust scoring (basic Sybil deterrent)
- Runs headless (daemon) or interactive REPL

## Build

```sh
cd chathouse
go mod tidy
go build ./cmd/chathoused
```

Pure Go; no CGO required (`modernc.org/sqlite`).

## Run

### Single node (interactive)

```sh
./chathoused --nick alice
```

### Two nodes on the same LAN (mDNS auto-discovery)

```sh
# terminal A
./chathoused --nick alice --tcp 7337 --udp 7338
# terminal B
./chathoused --nick bob   --tcp 7347 --udp 7348
```

They discover each other via `_chathouse._tcp.local.` and gossip. Type
messages in either REPL; they appear in the other.

### Manual bootstrap (no mDNS)

```sh
./chathoused --nick bob --bootstrap 10.0.0.10:7337,10.0.0.11:7337
```

### With feed ingestion

```sh
./chathoused --nick alice --feeds
```

RSS/CVE items are serialized as `KindFeed` envelopes and gossiped; other
nodes receive them as `[feeds] (source) title — url` lines.

### Ephemeral anonymous mode

```sh
./chathoused --ephemeral --nick ghost
```

### Web GUI

```sh
./chathoused --nick alice --gui 127.0.0.1:8080
# open http://127.0.0.1:8080
```

The GUI is a zero-dependency single-page app served by the daemon. It uses
Server-Sent Events for the live event stream and JSON HTTP for commands. The
listener is hard-locked to loopback (non-`127.0.0.1`/`::1` callers get 403)
because the GUI is unauthenticated — tunnel it with SSH if you need remote
access:

```sh
ssh -L 8080:127.0.0.1:8080 pi@node.local
```

You can run GUI + REPL simultaneously; both subscribe independently to the
node event bus.

## REPL commands

```
/join #chan       join or switch to channel
/part #chan       leave channel
/nick name        change nickname
/dm <hex> text    direct message a pubkey
/peers            list live transport peers
/who              list seen identities + trust score
/history [#ch]    show last 50 persisted messages
/id               show your fingerprint
/help             show help
/quit             exit
```

Any line not starting with `/` is sent as a message to the current channel.

## Deployment

### Docker

```sh
docker build -t chathouse -f deploy/Dockerfile .
docker run --rm -it --network host \
  -v chathouse-data:/home/chat/.chathouse \
  chathouse --nick docker --feeds
```

### systemd

```sh
sudo useradd -r -d /var/lib/chathouse -s /usr/sbin/nologin chathouse
sudo mkdir -p /var/lib/chathouse /etc/chathouse
sudo cp deploy/config.example.json /etc/chathouse/config.json
sudo install -m 0755 chathoused /usr/local/bin/chathoused
sudo cp deploy/systemd/chathouse.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now chathouse.service
```

### Multi-node mesh (LAN + Raspberry Pi)

1. Flash Raspberry Pi OS Lite, install the binary to `/usr/local/bin`.
2. Drop `config.json` in `/etc/chathouse/` (bootstrap peers optional — mDNS
   handles LAN auto-discovery).
3. Enable the systemd unit on each node.
4. Nodes without internet keep working; when a courier node reconnects it
   flushes the DTN queue to the mesh.

## Module map

```
chathouse/
├── cmd/chathoused/      daemon entrypoint
├── transport/           transport interface + tcp/udp/ble + bridge
├── protocol/            envelope, hashing, signing, gossip dedup
├── identity/            Ed25519 keypair + trust store
├── storage/             SQLite log + DTN queue
├── feeds/               RSS/CVE ingestion
├── cli/                 node engine + REPL
├── config/              json config
└── deploy/              Dockerfile + systemd + example config
```

## Security notes

- All envelopes are Ed25519-signed; unsigned or malformed frames are dropped
  and the author penalized.
- Replay window: ±10 min timestamp skew + 24 h dedup.
- Rate limiter: 50 msgs / 10 s per author.
- Banned authors (trust score ≤ -100) are ignored for 1 h.
- BLE transport ships as a stub interface suitable for wiring to
  `tinygo.org/x/bluetooth` or `github.com/go-ble/ble` on supported platforms.
- Optional Noise-protocol transport encryption is left as a drop-in for the
  `transport` interface (wrap `Broadcast`/`Incoming` with a Noise handshake
  per peer); Ed25519 signing gives integrity + authenticity end-to-end even
  without it.

## Ethics

This project is for **defensive** security collaboration: sharing CVEs,
advisories, conference talks, and coordination among authorized
practitioners. Do not use it to coordinate unauthorized access, distribute
malware, or target systems you do not own or have explicit permission to
test.
