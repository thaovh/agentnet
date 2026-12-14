package config

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

func TestAgentdConfigRoundTripAndPermissions(t *testing.T) {
	home := filepath.Join(t.TempDir(), "h")
	var c Agentd
	c.Relay.URL, c.Relay.Token = "wss://r/ws", "mt_secret"
	c.Machine.Role = "app"
	c.Runner.AllowedTools = []string{"Read", "Bash(npm test *)"}
	if err := WriteAgentd(home, c); err != nil {
		t.Fatal(err)
	}
	if runtime.GOOS != "windows" {
		st, _ := os.Stat(filepath.Join(home, "config.toml"))
		if st.Mode().Perm() != 0o600 {
			t.Fatalf("config holds the machine token: mode %v", st.Mode().Perm())
		}
		hs, _ := os.Stat(home)
		if hs.Mode().Perm() != 0o700 {
			t.Fatalf("home mode %v", hs.Mode().Perm())
		}
	}
	got, err := LoadAgentd(home)
	if err != nil || got.Relay.Token != "mt_secret" || got.Runner.AllowedTools[1] != "Bash(npm test *)" || len(got.Session) != 1 || got.Session[0].Name != "inbox" {
		t.Fatalf("%+v %v", got, err)
	}
}

func TestRelayDefaultsAndOverride(t *testing.T) {
	d := DefaultRelay()
	if d.Limits.MaxHops != 6 || d.Limits.AskTimeoutSec != 600 || d.Limits.MessagesPerMinute != 30 || d.Limits.NotifyTTLDays != 7 {
		t.Fatalf("%+v", d.Limits)
	}
	p := filepath.Join(t.TempDir(), "relay.toml")
	_ = os.WriteFile(p, []byte("[limits]\nmax_hops = 3\n"), 0o600)
	c, err := LoadRelay(p)
	if err != nil || c.Limits.MaxHops != 3 || c.Limits.MaxAsksPerTask != 10 {
		t.Fatalf("%+v %v", c.Limits, err)
	}
}
