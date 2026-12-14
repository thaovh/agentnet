// Command relay is the central server: channels, routing, task board, dashboard.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"agentnet/internal/config"
	"agentnet/internal/hub"
	"agentnet/internal/store"
	"agentnet/internal/web"
)

func usage() {
	fmt.Fprint(os.Stderr, `usage:
  relay serve [--config relay.toml]
  relay admin create-channel NAME [--config relay.toml]
  relay admin reset-token NAME [--config relay.toml]
`)
	os.Exit(2)
}

func main() {
	if len(os.Args) < 2 {
		usage()
	}
	switch os.Args[1] {
	case "serve":
		serve(os.Args[2:])
	case "admin":
		admin(os.Args[2:])
	default:
		usage()
	}
}

func load(fs *flag.FlagSet, args []string) config.Relay {
	path := fs.String("config", "", "path to relay.toml")
	_ = fs.Parse(args)
	cfg, err := config.LoadRelay(*path)
	if err != nil {
		log.Fatal(err)
	}
	return cfg
}

func admin(args []string) {
	if len(args) < 2 {
		usage()
	}
	fs := flag.NewFlagSet("admin", flag.ExitOnError)
	cfg := load(fs, args[2:])
	st, err := store.Open(cfg.Server.DBPath)
	if err != nil {
		log.Fatal(err)
	}
	defer st.Close()
	switch args[0] {
	case "create-channel":
		tok, err := st.CreateChannel(args[1])
		if err != nil {
			log.Fatal(err)
		}
		fmt.Printf("channel %q created.\nadmin token (shown once, store it safely):\n%s\n", args[1], tok)
	case "reset-token":
		tok, err := st.ResetAdminToken(args[1])
		if err != nil {
			log.Fatal(err)
		}
		fmt.Printf("new admin token for %q:\n%s\n", args[1], tok)
	default:
		usage()
	}
}

func serve(args []string) {
	fs := flag.NewFlagSet("serve", flag.ExitOnError)
	cfg := load(fs, args)
	tls := cfg.Server.TLSCert != "" && cfg.Server.TLSKey != ""
	if !tls && !cfg.Server.Insecure {
		log.Fatal("TLS is required: set tls_cert and tls_key in relay.toml (or insecure = true for local development only)")
	}
	st, err := store.Open(cfg.Server.DBPath)
	if err != nil {
		log.Fatal(err)
	}
	defer st.Close()
	h := hub.New(st, cfg)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go h.Run(ctx)
	srv := &http.Server{
		Addr: cfg.Server.Listen, Handler: web.NewServer(h, st, cfg, tls).Handler(),
		ReadHeaderTimeout: 10 * time.Second, IdleTimeout: 120 * time.Second,
	}
	go func() {
		<-ctx.Done()
		sc, c := context.WithTimeout(context.Background(), 5*time.Second)
		defer c()
		_ = srv.Shutdown(sc)
	}()
	log.Printf("relay listening on %s (tls=%v)", cfg.Server.Listen, tls)
	if tls {
		err = srv.ListenAndServeTLS(cfg.Server.TLSCert, cfg.Server.TLSKey)
	} else {
		log.Print("WARNING: running without TLS; development only")
		err = srv.ListenAndServe()
	}
	if err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatal(err)
	}
}
