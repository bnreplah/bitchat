package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/bnreplah/bitchat/chathouse/cli"
	"github.com/bnreplah/bitchat/chathouse/config"
	"github.com/bnreplah/bitchat/chathouse/gui"
)

func main() {
	cfgPath := flag.String("config", "", "path to config json")
	nick := flag.String("nick", "", "override nickname")
	dataDir := flag.String("data", "", "override data dir")
	tcpPort := flag.Int("tcp", 0, "override tcp port")
	udpPort := flag.Int("udp", 0, "override udp port")
	boot := flag.String("bootstrap", "", "comma-separated bootstrap addrs")
	ble := flag.Bool("ble", false, "enable BLE transport (stub)")
	feedsOn := flag.Bool("feeds", false, "enable feed ingestion")
	ephemeral := flag.Bool("ephemeral", false, "ephemeral identity")
	headless := flag.Bool("headless", false, "no REPL")
	guiAddr := flag.String("gui", "", "enable local web GUI on addr (e.g. 127.0.0.1:8080)")
	flag.Parse()

	cfg := config.Default()
	if *cfgPath != "" {
		c, err := config.Load(*cfgPath)
		if err != nil {
			log.Fatalf("config: %v", err)
		}
		cfg = c
	}
	if *nick != "" {
		cfg.Nick = *nick
	}
	if *dataDir != "" {
		cfg.DataDir = *dataDir
	}
	if *tcpPort != 0 {
		cfg.TCPPort = *tcpPort
	}
	if *udpPort != 0 {
		cfg.UDPPort = *udpPort
	}
	if *boot != "" {
		cfg.Bootstrap = strings.Split(*boot, ",")
	}
	if *ble {
		cfg.EnableBLE = true
	}
	if *feedsOn {
		cfg.Feeds = true
	}
	if *ephemeral {
		cfg.Ephemeral = true
	}

	n, err := cli.NewNode(cfg)
	if err != nil {
		log.Fatalf("node: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := n.Start(ctx); err != nil {
		log.Fatalf("start: %v", err)
	}

	var guiSrv *gui.Server
	if *guiAddr != "" {
		guiSrv = gui.New(n)
		if err := guiSrv.Start(*guiAddr); err != nil {
			log.Fatalf("gui: %v", err)
		}
	}

	sigc := make(chan os.Signal, 1)
	signal.Notify(sigc, os.Interrupt, syscall.SIGTERM)

	if *headless {
		go func() {
			for s := range n.Events() {
				log.Println(s)
			}
		}()
		<-sigc
		if guiSrv != nil {
			_ = guiSrv.Stop()
		}
		n.Stop()
		return
	}

	go func() {
		<-sigc
		cancel()
		if guiSrv != nil {
			_ = guiSrv.Stop()
		}
		n.Stop()
		os.Exit(0)
	}()

	r := cli.NewREPL(n)
	if err := r.Run(ctx); err != nil {
		log.Printf("repl: %v", err)
	}
}
