// Package runner is the only place that knows how to invoke the claude CLI.
// If the CLI's flags or JSON output change, this is the file to touch.
package runner

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
	"time"
)

type Opts struct {
	Bin          string
	Workdir      string
	SessionID    string // empty for the first run of a mailbox session
	Prompt       string // goes to stdin
	AllowedTools []string
	DeniedTools  []string
	MCPConfig    string // path to a JSON file declaring the agentnet server
	SystemPrompt string
	MaxBudgetUSD float64
	Timeout      time.Duration
	Env          []string // extra KEY=VALUE
	PassEnv      []string // extra variable names to keep from the daemon environment
}

type Result struct {
	SessionID string
	Text      string
	CostUSD   float64
	IsError   bool
	ExitCode  int
	Stderr    string
}

// Args builds the argument vector (exported for tests and docs).
func Args(o Opts) []string {
	a := []string{"-p", "--output-format", "json"}
	if o.SessionID != "" {
		a = append(a, "--resume", o.SessionID)
	}
	if o.MCPConfig != "" {
		a = append(a, "--mcp-config", o.MCPConfig)
	}
	if len(o.AllowedTools) > 0 {
		a = append(a, "--allowedTools", strings.Join(o.AllowedTools, ","))
	}
	if len(o.DeniedTools) > 0 {
		a = append(a, "--disallowedTools", strings.Join(o.DeniedTools, ","))
	}
	a = append(a, "--permission-mode", "dontAsk")
	if o.SystemPrompt != "" {
		a = append(a, "--append-system-prompt", o.SystemPrompt)
	}
	if o.MaxBudgetUSD > 0 {
		a = append(a, "--max-budget-usd", strconv.FormatFloat(o.MaxBudgetUSD, 'f', -1, 64))
	}
	return a
}

// Run executes one claude -p turn. A non-zero exit is reported in Result and
// as an error. On context cancel it sends SIGINT, then SIGTERM after 10s.
func Run(ctx context.Context, o Opts) (*Result, error) {
	if o.Timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, o.Timeout)
		defer cancel()
	}
	cmd := exec.CommandContext(ctx, o.Bin, Args(o)...)
	cmd.Dir = o.Workdir
	cmd.Env = append(SafeEnv(os.Environ(), o.PassEnv), o.Env...)
	cmd.Stdin = strings.NewReader(o.Prompt)
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	cmd.Cancel = func() error { return cmd.Process.Signal(os.Interrupt) }
	cmd.WaitDelay = 10 * time.Second // after this the process is killed

	err := cmd.Run()
	res := &Result{Stderr: truncate(stderr.String(), 2000)}
	if cmd.ProcessState != nil {
		res.ExitCode = cmd.ProcessState.ExitCode()
		if ws, ok := cmd.ProcessState.Sys().(syscall.WaitStatus); ok && ws.Signaled() {
			res.ExitCode = 128 + int(ws.Signal())
		}
	}
	if perr := parse(stdout.Bytes(), res); perr != nil && err == nil {
		err = perr
	}
	if err != nil {
		if ctx.Err() != nil {
			return res, fmt.Errorf("claude run cancelled: %w", ctx.Err())
		}
		return res, fmt.Errorf("claude exited %d: %w (%s)", res.ExitCode, err, firstLine(res.Stderr+" "+res.Text))
	}
	if res.IsError {
		return res, fmt.Errorf("claude reported an error: %s", firstLine(res.Text))
	}
	return res, nil
}

type jsonResult struct {
	Type      string  `json:"type"`
	SessionID string  `json:"session_id"`
	Result    string  `json:"result"`
	Cost      float64 `json:"total_cost_usd"`
	IsError   bool    `json:"is_error"`
}

func parse(b []byte, res *Result) error {
	b = bytes.TrimSpace(b)
	if len(b) == 0 {
		return errors.New("empty output from claude")
	}
	var one jsonResult
	if b[0] == '[' { // some versions emit an array of events
		var arr []jsonResult
		if err := json.Unmarshal(b, &arr); err != nil {
			return fmt.Errorf("unreadable claude output: %w", err)
		}
		for _, x := range arr {
			if x.Type == "result" {
				one = x
			}
		}
	} else if err := json.Unmarshal(b, &one); err != nil {
		return fmt.Errorf("unreadable claude output: %w", err)
	}
	res.SessionID, res.Text, res.CostUSD, res.IsError = one.SessionID, one.Result, one.Cost, one.IsError
	if res.SessionID == "" {
		return errors.New("claude output has no session_id")
	}
	return nil
}

func truncate(s string, n int) string {
	if len(s) > n {
		return s[:n]
	}
	return s
}

// firstLine squeezes s onto one line so it fits in a log message.
func firstLine(s string) string { return truncate(strings.Join(strings.Fields(s), " "), 400) }

var envKeep = []string{"PATH", "HOME", "USER", "LOGNAME", "SHELL", "LANG", "TERM", "TMPDIR", "TEMP", "TMP", "NO_COLOR",
	"HTTP_PROXY", "HTTPS_PROXY", "NO_PROXY", "ALL_PROXY",
	"SYSTEMROOT", "SYSTEMDRIVE", "WINDIR", "COMSPEC", "PATHEXT", "APPDATA", "LOCALAPPDATA", "USERPROFILE", "HOMEDRIVE", "HOMEPATH", "PROGRAMFILES", "PROGRAMDATA"}
var envKeepPrefix = []string{"LC_", "XDG_", "ANTHROPIC_", "CLAUDE_", "SSL_CERT_", "NODE_EXTRA_CA", "AGENTNET_"}

// SafeEnv keeps only the variables the CLI needs to run and log in. Cloud
// credentials, CI tokens and other secrets in the daemon's environment are not
// handed to a session that acts on messages from other machines; list a name in
// runner.pass_env to keep it.
func SafeEnv(env, extra []string) []string {
	keep := map[string]bool{}
	for _, k := range envKeep {
		keep[k] = true
	}
	for _, k := range extra {
		keep[strings.ToUpper(k)] = true
	}
	var out []string
	for _, kv := range env {
		name, _, ok := strings.Cut(kv, "=")
		if !ok {
			continue
		}
		up := strings.ToUpper(name)
		pass := keep[up]
		for _, p := range envKeepPrefix {
			if strings.HasPrefix(up, p) {
				pass = true
			}
		}
		if pass {
			out = append(out, kv)
		}
	}
	return out
}
