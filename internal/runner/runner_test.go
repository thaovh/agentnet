package runner

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

func script(t *testing.T, body string) string {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("shell script stand-in")
	}
	p := filepath.Join(t.TempDir(), "claude")
	if err := os.WriteFile(p, []byte("#!/bin/sh\n"+body), 0o755); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestArgs(t *testing.T) {
	a := strings.Join(Args(Opts{SessionID: "abc", MCPConfig: "/m.json", AllowedTools: []string{"Read", "mcp__agentnet"}, SystemPrompt: "sp", MaxBudgetUSD: 2}), "|")
	for _, want := range []string{"-p", "--output-format|json", "--resume|abc", "--mcp-config|/m.json", "--allowedTools|Read,mcp__agentnet", "--permission-mode|dontAsk", "--append-system-prompt|sp", "--max-budget-usd|2"} {
		if !strings.Contains(a, want) {
			t.Errorf("missing %q in %s", want, a)
		}
	}
	if strings.Contains(strings.Join(Args(Opts{}), " "), "--resume") || strings.Contains(strings.Join(Args(Opts{}), " "), "--bare") {
		t.Error("no --resume for a first run, and never --bare")
	}
}

func TestRunParsesObjectAndPassesStdin(t *testing.T) {
	bin := script(t, `cat > "$0.stdin"; echo '{"type":"result","session_id":"s-1","result":"ok","total_cost_usd":0.5,"is_error":false}'`)
	r, err := Run(context.Background(), Opts{Bin: bin, Workdir: t.TempDir(), Prompt: "hello there"})
	if err != nil || r.SessionID != "s-1" || r.Text != "ok" || r.CostUSD != 0.5 {
		t.Fatalf("%+v %v", r, err)
	}
	if b, _ := os.ReadFile(bin + ".stdin"); string(b) != "hello there" {
		t.Fatalf("stdin was %q", b)
	}
}

func TestRunParsesArrayOutput(t *testing.T) {
	bin := script(t, `echo '[{"type":"system"},{"type":"result","session_id":"s-2","result":"fine"}]'`)
	r, err := Run(context.Background(), Opts{Bin: bin})
	if err != nil || r.SessionID != "s-2" {
		t.Fatalf("%+v %v", r, err)
	}
}

func TestRunReportsFailures(t *testing.T) {
	bin := script(t, `echo "Error: Invalid MCP configuration:" >&2; exit 1`)
	r, err := Run(context.Background(), Opts{Bin: bin})
	if err == nil || r.ExitCode != 1 || !strings.Contains(err.Error(), "Invalid MCP configuration") {
		t.Fatalf("%+v %v", r, err)
	}
	bin = script(t, `echo '{"session_id":"s","result":"boom","is_error":true}'`)
	if _, err := Run(context.Background(), Opts{Bin: bin}); err == nil {
		t.Fatal("is_error must fail")
	}
	bin = script(t, `echo 'not json'`)
	if _, err := Run(context.Background(), Opts{Bin: bin}); err == nil {
		t.Fatal("unreadable output must fail")
	}
}

func TestRunCancelSendsInterrupt(t *testing.T) {
	bin := script(t, `trap 'echo interrupted > "$0.sig"; exit 130' INT; echo up > "$0.up"; sleep 30 >/dev/null 2>&1 & wait`)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { // cancel only once the script has installed its trap
		for i := 0; i < 200; i++ {
			if _, err := os.Stat(bin + ".up"); err == nil {
				break
			}
			time.Sleep(20 * time.Millisecond)
		}
		cancel()
	}()
	start := time.Now()
	r, err := Run(ctx, Opts{Bin: bin})
	if err == nil || time.Since(start) > 8*time.Second {
		t.Fatalf("must stop promptly: %v after %s", err, time.Since(start))
	}
	if b, _ := os.ReadFile(bin + ".sig"); !strings.Contains(string(b), "interrupted") || r.ExitCode != 130 {
		t.Fatalf("SIGINT should be sent first (exit %d)", r.ExitCode)
	}
}

func TestSafeEnvDropsSecrets(t *testing.T) {
	in := []string{"PATH=/bin", "HOME=/h", "AWS_SECRET_ACCESS_KEY=x", "GITHUB_TOKEN=y", "ANTHROPIC_API_KEY=k", "LC_ALL=C", "MY_PASS=z", "XDG_CONFIG_HOME=/c"}
	got := strings.Join(SafeEnv(in, []string{"my_pass"}), " ")
	for _, want := range []string{"PATH=/bin", "HOME=/h", "ANTHROPIC_API_KEY=k", "LC_ALL=C", "MY_PASS=z", "XDG_CONFIG_HOME=/c"} {
		if !strings.Contains(got, want) {
			t.Errorf("must keep %s: %s", want, got)
		}
	}
	for _, bad := range []string{"AWS_SECRET", "GITHUB_TOKEN"} {
		if strings.Contains(got, bad) {
			t.Errorf("must drop %s: %s", bad, got)
		}
	}
}

func TestArgsDeniedToolsAreDisallowed(t *testing.T) {
	a := Args(Opts{AllowedTools: []string{"Read"}, DeniedTools: []string{"Bash(git push --force *)", "Bash(git push -f *)"}})
	j := strings.Join(a, " ")
	if !strings.Contains(j, "--disallowedTools Bash(git push --force *),Bash(git push -f *)") {
		t.Fatalf("%v", a)
	}
	if strings.Contains(strings.Join(Args(Opts{}), " "), "disallowedTools") {
		t.Fatal("no denied tools, no flag")
	}
}
