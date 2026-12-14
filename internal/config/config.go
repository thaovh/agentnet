// Package config loads the TOML files of relay and agentd.
package config

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"

	"github.com/pelletier/go-toml/v2"
)

type Relay struct {
	Server struct {
		Listen   string `toml:"listen"`
		TLSCert  string `toml:"tls_cert"`
		TLSKey   string `toml:"tls_key"`
		DBPath   string `toml:"db_path"`
		Insecure bool   `toml:"insecure"` // allow plain HTTP/WS (dev only)
		// TrustedProxies lists the addresses (or CIDRs) of reverse proxies in front of
		// the relay. Only for a request that arrives from one of them is the client
		// address read from X-Forwarded-For; otherwise the socket address is used.
		TrustedProxies []string `toml:"trusted_proxies"`
	} `toml:"server"`
	Limits struct {
		MaxHops           int `toml:"max_hops"`
		MaxAsksPerTask    int `toml:"max_asks_per_task"`
		AskTimeoutSec     int `toml:"ask_timeout_sec"`
		MessagesPerMinute int `toml:"messages_per_minute"`
		NotifyTTLDays     int `toml:"notify_ttl_days"`
		RedeliverAfterSec int `toml:"redeliver_after_sec"`
		ReadyStaleMin     int `toml:"ready_stale_min"`
	} `toml:"limits"`
}

func DefaultRelay() Relay {
	var c Relay
	c.Server.Listen = ":8443"
	c.Server.DBPath = "relay.db"
	c.Limits.MaxHops = 6
	c.Limits.MaxAsksPerTask = 10
	c.Limits.AskTimeoutSec = 600
	c.Limits.MessagesPerMinute = 30
	c.Limits.NotifyTTLDays = 7
	c.Limits.RedeliverAfterSec = 30
	c.Limits.ReadyStaleMin = 30
	return c
}

func LoadRelay(path string) (Relay, error) {
	c := DefaultRelay()
	if path == "" {
		return c, nil
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return c, err
	}
	if err := toml.Unmarshal(b, &c); err != nil {
		return c, fmt.Errorf("%s: %w", path, err)
	}
	return c, nil
}

type Session struct {
	Name string `toml:"name"`
}

type Agentd struct {
	Relay struct {
		URL      string `toml:"url"`
		Token    string `toml:"token"`
		Insecure bool   `toml:"insecure"` // skip nothing; only allows ws:// to non-TLS dev relays
	} `toml:"relay"`
	Machine struct {
		ID      string `toml:"id"`
		Role    string `toml:"role"`
		Channel string `toml:"channel"`
	} `toml:"machine"`
	Runner struct {
		ClaudeBin    string   `toml:"claude_bin"`
		Workdir      string   `toml:"workdir"`
		AllowedTools []string `toml:"allowed_tools"`
		// WorkTools are added to a run only while this role has a task that is ready,
		// in progress or being approved: push, pull requests, staging deploy.
		WorkTools   []string `toml:"work_tools"`
		DeniedTools []string `toml:"denied_tools"`
		// ProductionDeploy is the one command an admin approval unlocks, for the
		// run that handles the approval message only.
		ProductionDeploy string   `toml:"production_deploy"`
		MaxWakesPerHour  int      `toml:"max_wakes_per_hour"`
		MaxBudgetUSD     float64  `toml:"max_budget_usd"`
		TimeoutMin       int      `toml:"timeout_min"`
		BridgeBin        string   `toml:"bridge_bin"`
		PassEnv          []string `toml:"pass_env"` // extra env var names handed to the CLI
	} `toml:"runner"`
	Session []Session `toml:"session"`
}

// Home returns the agentd state directory: $AGENTNET_HOME or ~/.agentnet.
func Home() string {
	if h := os.Getenv("AGENTNET_HOME"); h != "" {
		return h
	}
	if runtime.GOOS == "windows" {
		if d := os.Getenv("APPDATA"); d != "" {
			return filepath.Join(d, "agentnet")
		}
	}
	h, _ := os.UserHomeDir()
	return filepath.Join(h, ".agentnet")
}

func LoadAgentd(home string) (Agentd, error) {
	var c Agentd
	c.Runner.ClaudeBin = "claude"
	c.Runner.MaxWakesPerHour = 20
	c.Runner.MaxBudgetUSD = 2.0
	c.Runner.TimeoutMin = 30
	b, err := os.ReadFile(filepath.Join(home, "config.toml"))
	if err != nil {
		return c, err
	}
	if err := toml.Unmarshal(b, &c); err != nil {
		return c, err
	}
	if len(c.Session) == 0 {
		c.Session = []Session{{Name: "inbox"}}
	}
	return c, nil
}

// WriteAgentd writes config.toml with mode 0600 (it contains the machine token).
func WriteAgentd(home string, c Agentd) error {
	if err := os.MkdirAll(home, 0o700); err != nil {
		return err
	}
	_ = os.Chmod(home, 0o700)
	b, err := toml.Marshal(c)
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(home, "config.toml"), b, 0o600)
}
