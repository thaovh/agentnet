// Command bridge is the MCP server (stdio) that Claude Code launches.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"

	"agentnet/internal/bridge"
	"agentnet/internal/config"
)

func main() {
	home := flag.String("home", config.Home(), "agentd state directory")
	session := flag.String("session", "", "mailbox session this bridge serves")
	hops := flag.Int("hops", 0, "hop count of the message that triggered this run")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	b := &bridge.Bridge{Home: *home, Session: *session, Hops: *hops}
	if err := b.Run(ctx); err != nil && ctx.Err() == nil {
		fmt.Fprintln(os.Stderr, "bridge:", err)
		os.Exit(1)
	}
}
