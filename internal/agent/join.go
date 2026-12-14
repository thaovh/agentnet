package agent

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"agentnet/internal/config"
)

type JoinOpts struct {
	Relay     string // wss://host[:port][/ws] or https://host[:port]
	Invite    string
	Home      string
	Workdir   string
	BridgeBin string
	Insecure  bool // allow plain http/ws (development only)
}

// Join redeems an invite and writes config.toml (0600) and bridge-mcp.json.
func Join(o JoinOpts) (*config.Agentd, error) {
	u, err := url.Parse(o.Relay)
	if err != nil || u.Host == "" {
		return nil, fmt.Errorf("bad relay url %q", o.Relay)
	}
	httpScheme, wsScheme := "https", "wss"
	switch u.Scheme {
	case "ws", "http":
		if !o.Insecure {
			return nil, fmt.Errorf("refusing plain %s:// to the relay: tokens would travel unencrypted (use wss://, or --insecure for local development)", u.Scheme)
		}
		httpScheme, wsScheme = "http", "ws"
	case "wss", "https":
	default:
		return nil, fmt.Errorf("relay url must start with wss:// or https://")
	}
	body, _ := json.Marshal(map[string]string{"invite": o.Invite})
	cl := &http.Client{Timeout: 20 * time.Second}
	resp, err := cl.Post(httpScheme+"://"+u.Host+"/api/join", "application/json", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<16))
	if resp.StatusCode != 200 {
		return nil, fmt.Errorf("join failed (%d): %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	var j struct {
		MachineID string `json:"machine_id"`
		Role      string `json:"role"`
		Channel   string `json:"channel"`
		Token     string `json:"token"`
	}
	if err := json.Unmarshal(raw, &j); err != nil || j.Token == "" {
		return nil, fmt.Errorf("unexpected join response")
	}
	var c config.Agentd
	c.Relay.URL = wsScheme + "://" + u.Host + "/ws"
	c.Relay.Token = j.Token
	c.Machine.ID, c.Machine.Role, c.Machine.Channel = j.MachineID, j.Role, j.Channel
	c.Runner.ClaudeBin = "claude"
	c.Runner.Workdir, _ = filepath.Abs(o.Workdir)
	c.Runner.AllowedTools = []string{"Read", "Edit", "Write", "Bash(npm test *)", "Bash(git add *)", "Bash(git commit *)", "mcp__agentnet"}
	// Added to a run only while this role has a ready or in-progress task.
	c.Runner.WorkTools = []string{
		"Bash(git push origin agent/" + j.Role + "/*)",
		"Bash(gh pr create *)", "Bash(gh pr checks *)", "Bash(gh run view *)",
		"Bash(./scripts/deploy-staging.sh)",
	}
	c.Runner.DeniedTools = []string{
		"Bash(git push --force *)", "Bash(git push -f *)", "Bash(git push --force-with-lease *)", "Bash(git push * --force*)", "Bash(git push * -f *)",
		"Bash(git commit *--no-verify*)", "Bash(git commit --amend *)", "Bash(git commit * --amend*)",
	}
	c.Runner.ProductionDeploy = "./scripts/deploy-production.sh" // unlocked only by an admin approval
	c.Runner.MaxWakesPerHour = 20
	c.Runner.MaxBudgetUSD = 2.0
	c.Runner.TimeoutMin = 30
	c.Runner.BridgeBin = o.BridgeBin
	c.Session = []config.Session{{Name: "inbox"}}
	home, _ := filepath.Abs(o.Home)
	if err := config.WriteAgentd(home, c); err != nil {
		return nil, err
	}
	// A new identity must not inherit queued messages or resumable sessions
	// of the previous one. Stop agentd before re-joining a home.
	for _, suf := range []string{"", "-wal", "-shm"} {
		os.Remove(filepath.Join(home, "agentd.db"+suf))
	}
	mcp := map[string]any{"mcpServers": map[string]any{"agentnet": map[string]any{
		"command": c.Runner.BridgeBin, "args": []string{"--home", home},
	}}}
	b, _ := json.MarshalIndent(mcp, "", "  ")
	if err := os.WriteFile(filepath.Join(home, "bridge-mcp.json"), b, 0o600); err != nil {
		return nil, err
	}
	return &c, nil
}
