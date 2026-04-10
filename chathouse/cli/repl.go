package cli

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/bnreplah/bitchat/chathouse/protocol"
)

// REPL is a simple line-based interactive shell.
type REPL struct {
	node *Node
	in   io.Reader
	out  io.Writer
}

func NewREPL(n *Node) *REPL {
	return &REPL{node: n, in: os.Stdin, out: os.Stdout}
}

func (r *REPL) Run(ctx context.Context) error {
	fmt.Fprintf(r.out, "chathouse %s — type /help\n", r.node.Fingerprint())
	go r.drainEvents()

	sc := bufio.NewScanner(r.in)
	sc.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	for {
		fmt.Fprintf(r.out, "[%s]> ", r.node.CurrentChannel())
		if !sc.Scan() {
			return sc.Err()
		}
		line := strings.TrimRight(sc.Text(), "\r\n")
		if line == "" {
			continue
		}
		if err := r.dispatch(line); err != nil {
			fmt.Fprintf(r.out, "err: %v\n", err)
		}
		select {
		case <-ctx.Done():
			return nil
		default:
		}
	}
}

func (r *REPL) drainEvents() {
	for s := range r.node.Events() {
		fmt.Fprintf(r.out, "\n%s\n[%s]> ", s, r.node.CurrentChannel())
	}
}

func (r *REPL) dispatch(line string) error {
	cmd, args, text, err := protocol.ParseCommand(line)
	if err != nil {
		return err
	}
	switch cmd {
	case "msg":
		return r.node.Say(text)
	case "help":
		fmt.Fprintln(r.out, helpText)
		return nil
	case "join":
		if len(args) == 0 {
			return fmt.Errorf("usage: /join #channel")
		}
		return r.node.SetChannel(args[0])
	case "part":
		if len(args) == 0 {
			return fmt.Errorf("usage: /part #channel")
		}
		return r.node.Part(args[0])
	case "nick":
		if len(args) == 0 {
			return fmt.Errorf("usage: /nick name")
		}
		return r.node.SetNick(args[0])
	case "peers":
		for _, p := range r.node.Peers() {
			fmt.Fprintln(r.out, "-", p)
		}
		return nil
	case "who":
		for _, p := range r.node.TrustedPeers() {
			fmt.Fprintf(r.out, "- %s score=%d nick=%s\n", fmt.Sprintf("%x", p.Pubkey)[:16], p.Score, p.Nick)
		}
		return nil
	case "history":
		ch := r.node.CurrentChannel()
		if len(args) > 0 {
			ch = args[0]
		}
		recs, err := r.node.History(ch, 50)
		if err != nil {
			return err
		}
		for _, rec := range recs {
			fmt.Fprintf(r.out, "%d %x %s\n", rec.TS, rec.Author[:4], string(rec.Payload))
		}
		return nil
	case "dm":
		if len(args) < 1 {
			return fmt.Errorf("usage: /dm <pubkey-hex> <text>")
		}
		return r.node.DM(args[0], text)
	case "id":
		fmt.Fprintf(r.out, "fingerprint: %s\n", r.node.Fingerprint())
		return nil
	case "quit", "exit":
		r.node.Stop()
		os.Exit(0)
	}
	return fmt.Errorf("unknown command /%s", cmd)
}

const helpText = `commands:
  /join #chan     join or switch to channel
  /part #chan     leave channel
  /nick name      change nickname
  /dm hex text    direct message
  /peers          list live transport peers
  /who            list seen identities + trust score
  /history [#ch]  show last 50 messages
  /id             show your fingerprint
  /help           this help
  /quit           exit
any other line sends text to current channel`
