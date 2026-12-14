// Command agentd is the per-machine daemon: it keeps the relay connection,
// stores incoming messages and wakes Claude Code to handle them.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"agentnet/internal/agent"
	"agentnet/internal/config"
	"agentnet/internal/localrpc"
)

func usage() {
	fmt.Fprint(os.Stderr, `usage:
  agentd join --relay wss://host --invite CODE [--workdir DIR] [--bridge-bin PATH] [--home DIR] [--insecure]
  agentd run [--home DIR]
  agentd status [--home DIR]
`)
	os.Exit(2)
}

func main() {
	if len(os.Args) < 2 {
		usage()
	}
	switch os.Args[1] {
	case "join":
		join(os.Args[2:])
	case "run":
		run(os.Args[2:])
	case "status":
		status(os.Args[2:])
	default:
		usage()
	}
}

func homeFlag(fs *flag.FlagSet) *string {
	return fs.String("home", config.Home(), "state directory (default $AGENTNET_HOME or ~/.agentnet)")
}

func join(args []string) {
	fs := flag.NewFlagSet("join", flag.ExitOnError)
	home := homeFlag(fs)
	relay := fs.String("relay", "", "relay URL, e.g. wss://relay.example.com")
	invite := fs.String("invite", "", "one-time invite code")
	workdir := fs.String("workdir", ".", "repository Claude Code should work in")
	bridge := fs.String("bridge-bin", "", "path to the bridge binary (default: next to agentd)")
	insecure := fs.Bool("insecure", false, "allow ws:// (development only)")
	_ = fs.Parse(args)
	if *relay == "" || *invite == "" {
		usage()
	}
	if *bridge == "" {
		if exe, err := os.Executable(); err == nil {
			cand := filepath.Join(filepath.Dir(exe), "bridge")
			if _, err := os.Stat(cand); err == nil {
				*bridge = cand
			}
		}
		if *bridge == "" {
			if p, err := exec.LookPath("bridge"); err == nil {
				*bridge, _ = filepath.Abs(p)
			}
		}
		if *bridge == "" {
			fmt.Fprintln(os.Stderr, "cannot find the bridge binary; pass --bridge-bin")
			os.Exit(1)
		}
	} else {
		*bridge, _ = filepath.Abs(*bridge)
	}
	c, err := agent.Join(agent.JoinOpts{Relay: *relay, Invite: *invite, Home: *home, Workdir: *workdir, BridgeBin: *bridge, Insecure: *insecure})
	if err != nil {
		fmt.Fprintln(os.Stderr, "join:", err)
		os.Exit(1)
	}
	fmt.Fprintln(os.Stderr, "NOTE: woken sessions may use Read, Edit, Write and `Bash(npm test *)` (runner.allowed_tools in config.toml). Editing files and then running tests can execute code a peer's message talked the model into writing; narrow the list (for example Read only) if you do not trust every role in the channel.")
	fmt.Printf("joined channel %q as role %q (machine %s).\nconfig written to %s (mode 0600). Start with: agentd run\n", c.Machine.Channel, c.Machine.Role, c.Machine.ID, filepath.Join(*home, "config.toml"))
}

func run(args []string) {
	fs := flag.NewFlagSet("run", flag.ExitOnError)
	home := homeFlag(fs)
	_ = fs.Parse(args)
	cfg, err := config.LoadAgentd(*home)
	if err != nil {
		fmt.Fprintln(os.Stderr, "config:", err)
		os.Exit(1)
	}
	d, err := agent.New(*home, cfg)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	defer d.Close()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := d.Serve(ctx); err != nil {
		fmt.Fprintln(os.Stderr, "agentd:", err)
		os.Exit(1)
	}
}

func status(args []string) {
	fs := flag.NewFlagSet("status", flag.ExitOnError)
	home := homeFlag(fs)
	_ = fs.Parse(args)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var out map[string]any
	if err := localrpc.Call(ctx, *home, "agentd.status", nil, &out); err != nil {
		fmt.Fprintln(os.Stderr, "agentd is not running:", err)
		os.Exit(1)
	}
	b, _ := json.MarshalIndent(out, "", "  ")
	fmt.Println(string(b))
}
