// Command fakeclaude imitates `claude -p` for tests. It reads the wake-up
// prompt on stdin, reads --mcp-config to find agentd, and acts like a tiny
// agent: it answers questions and works tasks through the local RPC socket.
// Behaviour can be tuned with FAKE_CLAUDE_* env vars.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"regexp"
	"strings"
	"time"

	"agentnet/internal/localrpc"
)

var blockRe = regexp.MustCompile(`(?s)<channel-message id="([^"]*)" from="([^"]*)" type="([^"]*)" task="([^"]*)" hops="([^"]*)"[^>]*>\n(.*?)\n</channel-message>`)

func main() {
	var cfgPath, resume string
	for i, a := range os.Args {
		switch a {
		case "--mcp-config":
			cfgPath = os.Args[i+1]
		case "--resume":
			resume = os.Args[i+1]
		}
	}
	in, _ := io.ReadAll(os.Stdin)
	if f := os.Getenv("FAKE_CLAUDE_LOG"); f != "" {
		fh, _ := os.OpenFile(f, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
		fmt.Fprintf(fh, "ARGS %q RESUME=%s\n%s\n---\n", os.Args[1:], resume, in)
		fh.Close()
	}
	if os.Getenv("FAKE_CLAUDE_FAIL") != "" {
		fmt.Fprintln(os.Stderr, "boom")
		os.Exit(1)
	}
	sid := resume
	if sid == "" {
		sid = fmt.Sprintf("fake-%d", time.Now().UnixNano())
	}
	home, hops := bridgeArgs(cfgPath)
	var did []string
	for _, m := range blockRe.FindAllStringSubmatch(string(in), -1) {
		id, from, typ, task, body := m[1], m[2], m[3], m[4], m[6]
		switch typ {
		case "ask":
			if h := os.Getenv("FAKE_CLAUDE_ASK_BACK"); h != "" && !strings.Contains(body, "[back]") {
				// ask the asker something first, then answer
				var r map[string]any
				_ = localrpc.Call(context.Background(), home, "channel.ask", map[string]any{"to": []string{from}, "question": "[back] ok?", "timeout_sec": 20, "hops": hops, "task": task}, &r)
			}
			err := localrpc.Call(context.Background(), home, "channel.answer", map[string]any{"reply_to": id, "body": "answer to: " + body, "hops": hops}, nil)
			did = append(did, fmt.Sprintf("answered %s err=%v", id, err))
		case "task_ready":
			e1 := localrpc.Call(context.Background(), home, "task.update", map[string]any{"id": task, "status": "in_progress"}, nil)
			var e2 error
			if os.Getenv("FAKE_CLAUDE_TASK_FAIL") != "" {
				e2 = localrpc.Call(context.Background(), home, "task.update", map[string]any{"id": task, "status": "failed", "note": "fake failure"}, nil)
			} else {
				e2 = localrpc.Call(context.Background(), home, "task.update", map[string]any{"id": task, "status": "done", "note": "fake done", "ref": map[string]string{"commit": "fake123"}}, nil)
			}
			did = append(did, fmt.Sprintf("task %s %v %v", task, e1, e2))
		}
	}
	if d := os.Getenv("FAKE_CLAUDE_SLEEP_MS"); d != "" {
		var ms int
		fmt.Sscan(d, &ms)
		time.Sleep(time.Duration(ms) * time.Millisecond)
	}
	out, _ := json.Marshal(map[string]any{"type": "result", "subtype": "success", "is_error": false, "session_id": sid,
		"result": strings.Join(did, "; "), "total_cost_usd": 0.001})
	fmt.Println(string(out))
}

func bridgeArgs(cfgPath string) (home string, hops int) {
	b, err := os.ReadFile(cfgPath)
	if err != nil {
		return "", 0
	}
	var c struct {
		MCPServers map[string]struct {
			Args []string `json:"args"`
		} `json:"mcpServers"`
	}
	_ = json.Unmarshal(b, &c)
	a := c.MCPServers["agentnet"].Args
	for i := 0; i+1 < len(a); i++ {
		switch a[i] {
		case "--home":
			home = a[i+1]
		case "--hops":
			fmt.Sscan(a[i+1], &hops)
		}
	}
	return
}
