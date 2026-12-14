// Command relayctl administers a relay and sends messages from hooks and CI.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/pelletier/go-toml/v2"

	"agentnet/internal/config"
	"agentnet/internal/localrpc"
	"agentnet/internal/protocol"
)

const usageText = `relayctl: administer a relay and send messages

admin (needs --relay URL and --token ADMIN_TOKEN, or RELAY_URL / RELAY_ADMIN_TOKEN, or ~/.agentnet/admin.toml):
  relayctl invite --role ROLE
  relayctl machines
  relayctl revoke --machine ID
  relayctl task add --id T1 --title TEXT --owner ROLE [--depends T0,T2] [--priority N]
  relayctl task list
  relayctl task set ID [--status S] [--depends T0,T2] [--owner ROLE] [--priority N]
  relayctl task rm ID
  relayctl messages [--after ID] [--limit N]
  relayctl topic new --title TEXT --body TEXT --roles backend,app,web [--after app=backend,web=backend]
  relayctl topic list
  relayctl topic show ID
  relayctl topic reply ID --body TEXT [--to ROLE[,ROLE]] [--approve deploy_production]
  relayctl topic close ID

send (through the local agentd, or straight to the relay with --relay and --token MACHINE_TOKEN / RELAY_MACHINE_TOKEN):
  relayctl post --to ROLE[,ROLE|*] --body TEXT [--commit SHA|auto] [--openapi PATH] [--url URL] [--task T1] [--done]
  relayctl peers
`

func main() {
	if len(os.Args) < 2 {
		fmt.Fprint(os.Stderr, usageText)
		os.Exit(2)
	}
	var err error
	switch os.Args[1] {
	case "invite":
		err = cmdInvite(os.Args[2:])
	case "machines":
		err = cmdMachines(os.Args[2:])
	case "revoke":
		err = cmdRevoke(os.Args[2:])
	case "task":
		err = cmdTask(os.Args[2:])
	case "messages":
		err = cmdMessages(os.Args[2:])
	case "topic":
		err = cmdTopic(os.Args[2:])
	case "post":
		err = cmdPost(os.Args[2:])
	case "peers":
		err = cmdPeers(os.Args[2:])
	default:
		fmt.Fprint(os.Stderr, usageText)
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "relayctl:", err)
		os.Exit(1)
	}
}

type conn struct{ base, token string }

func addConnFlags(fs *flag.FlagSet, tokenEnv string) func() (conn, error) {
	relay := fs.String("relay", "", "relay base URL, e.g. https://relay.example.com")
	token := fs.String("token", "", "token (or env "+tokenEnv+")")
	insecure := fs.Bool("insecure", false, "allow http:// (development only)")
	return func() (conn, error) {
		c := conn{base: *relay, token: *token}
		if c.base == "" {
			c.base = os.Getenv("RELAY_URL")
		}
		if c.token == "" {
			c.token = os.Getenv(tokenEnv)
		}
		if (c.base == "" || c.token == "") && tokenEnv == "RELAY_ADMIN_TOKEN" {
			var f struct{ URL, Token string }
			if b, err := os.ReadFile(filepath.Join(config.Home(), "admin.toml")); err == nil && toml.Unmarshal(b, &f) == nil {
				if c.base == "" {
					c.base = f.URL
				}
				if c.token == "" {
					c.token = f.Token
				}
			}
		}
		c.token = strings.TrimSpace(c.token) // a token read from a file or env often has a trailing newline
		if c.base == "" {
			return c, fmt.Errorf("relay URL missing (--relay or RELAY_URL)")
		}
		c.base = strings.TrimRight(strings.NewReplacer("wss://", "https://", "ws://", "http://").Replace(c.base), "/")
		if u, err := url.Parse(c.base); err != nil || u.Host == "" {
			return c, fmt.Errorf("bad relay URL")
		} else {
			c.base = u.Scheme + "://" + u.Host
			if u.Scheme == "http" && !*insecure {
				return c, fmt.Errorf("refusing plain http:// (the token would travel unencrypted); use https or --insecure for local development")
			}
		}
		if c.token == "" {
			return c, fmt.Errorf("token missing (--token or %s)", tokenEnv)
		}
		return c, nil
	}
}

func (c conn) do(method, path string, in any) ([]byte, error) {
	var rd io.Reader
	if in != nil {
		b, _ := json.Marshal(in)
		rd = bytes.NewReader(b)
	}
	req, _ := http.NewRequest(method, c.base+path, rd)
	req.Header.Set("Authorization", "Bearer "+c.token)
	if in != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := (&http.Client{Timeout: 30 * time.Second}).Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if resp.StatusCode >= 300 {
		var e struct{ Error string }
		if json.Unmarshal(b, &e) == nil && e.Error != "" {
			return nil, fmt.Errorf("%s (HTTP %d)", e.Error, resp.StatusCode)
		}
		return nil, fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	return b, nil
}

func pretty(b []byte) {
	var out bytes.Buffer
	if json.Indent(&out, b, "", "  ") == nil {
		fmt.Println(out.String())
	} else if len(b) > 0 {
		fmt.Println(string(b))
	}
}

func adminConn(fs *flag.FlagSet, args []string) (conn, error) {
	get := addConnFlags(fs, "RELAY_ADMIN_TOKEN")
	return func() (conn, error) { _ = fs.Parse(args); return get() }()
}

func cmdInvite(args []string) error {
	fs := flag.NewFlagSet("invite", flag.ExitOnError)
	role := fs.String("role", "", "role the new machine will have")
	c, err := adminConn(fs, args)
	if err != nil {
		return err
	}
	b, err := c.do("POST", "/api/invites", map[string]string{"role": *role})
	if err != nil {
		return err
	}
	var r struct {
		Code    string `json:"code"`
		Expires int64  `json:"expires_at"`
	}
	_ = json.Unmarshal(b, &r)
	fmt.Printf("invite code (single use, expires %s):\n%s\n", time.Unix(r.Expires, 0).Format(time.RFC3339), r.Code)
	return nil
}

func cmdMachines(args []string) error {
	fs := flag.NewFlagSet("machines", flag.ExitOnError)
	c, err := adminConn(fs, args)
	if err != nil {
		return err
	}
	b, err := c.do("GET", "/api/machines", nil)
	if err == nil {
		pretty(b)
	}
	return err
}

func cmdRevoke(args []string) error {
	fs := flag.NewFlagSet("revoke", flag.ExitOnError)
	id := fs.String("machine", "", "machine id")
	c, err := adminConn(fs, args)
	if err != nil {
		return err
	}
	if _, err = c.do("DELETE", "/api/machines/"+url.PathEscape(*id), nil); err == nil {
		fmt.Println("revoked", *id)
	}
	return err
}

func splitCSV(s string) []string {
	out := []string{}
	for _, p := range strings.Split(s, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

func cmdTask(args []string) error {
	if len(args) == 0 {
		return fmt.Errorf("task add|list|set|rm")
	}
	sub, rest := args[0], args[1:]
	fs := flag.NewFlagSet("task "+sub, flag.ExitOnError)
	switch sub {
	case "add":
		id := fs.String("id", "", "task id")
		title := fs.String("title", "", "title")
		owner := fs.String("owner", "", "owner role")
		deps := fs.String("depends", "", "comma separated task ids")
		prio := fs.Int("priority", 0, "higher runs first")
		c, err := adminConn(fs, rest)
		if err != nil {
			return err
		}
		b, err := c.do("POST", "/api/tasks", protocol.Task{ID: *id, Title: *title, OwnerRole: *owner, DependsOn: splitCSV(*deps), Priority: *prio})
		if err == nil {
			pretty(b)
		}
		return err
	case "list":
		c, err := adminConn(fs, rest)
		if err != nil {
			return err
		}
		b, err := c.do("GET", "/api/tasks", nil)
		if err != nil {
			return err
		}
		var ts []protocol.Task
		_ = json.Unmarshal(b, &ts)
		for _, t := range ts {
			fmt.Printf("%-8s %-12s %-12s deps=[%s] %s\n", t.ID, t.Status, t.OwnerRole, strings.Join(t.DependsOn, ","), t.Title)
		}
		return nil
	case "set", "rm":
		if len(rest) == 0 || strings.HasPrefix(rest[0], "-") {
			return fmt.Errorf("task %s ID [flags]", sub)
		}
		id := rest[0]
		rest = rest[1:]
		status := fs.String("status", "", "force a status (admin override)")
		deps := fs.String("depends", "\x00", "comma separated task ids")
		owner := fs.String("owner", "", "owner role")
		prio := fs.Int("priority", -1<<31, "priority")
		c, err := adminConn(fs, rest)
		if err != nil {
			return err
		}
		if sub == "rm" {
			_, err = c.do("DELETE", "/api/tasks/"+url.PathEscape(id), nil)
			return err
		}
		patch := map[string]any{}
		if *status != "" {
			patch["status"] = *status
		}
		if *deps != "\x00" {
			patch["depends_on"] = splitCSV(*deps)
		}
		if *owner != "" {
			patch["owner_role"] = *owner
		}
		if *prio != -1<<31 {
			patch["priority"] = *prio
		}
		b, err := c.do("PATCH", "/api/tasks/"+url.PathEscape(id), patch)
		if err == nil {
			pretty(b)
		}
		return err
	}
	return fmt.Errorf("unknown task subcommand %q", sub)
}

func cmdMessages(args []string) error {
	fs := flag.NewFlagSet("messages", flag.ExitOnError)
	after := fs.String("after", "", "only messages after this id")
	limit := fs.Int("limit", 50, "max messages")
	c, err := adminConn(fs, args)
	if err != nil {
		return err
	}
	b, err := c.do("GET", fmt.Sprintf("/api/messages?after=%s&limit=%d", url.QueryEscape(*after), *limit), nil)
	if err == nil {
		pretty(b)
	}
	return err
}

func cmdPeers(args []string) error {
	fs := flag.NewFlagSet("peers", flag.ExitOnError)
	home := fs.String("home", config.Home(), "agentd state directory")
	_ = fs.Parse(args)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	var out json.RawMessage
	if err := localrpc.Call(ctx, *home, "channel.peers", nil, &out); err != nil {
		return err
	}
	pretty(out)
	return nil
}

func cmdPost(args []string) error {
	fs := flag.NewFlagSet("post", flag.ExitOnError)
	to := fs.String("to", "", "recipients: role[,role] or *")
	body := fs.String("body", "", "message text (or - to read stdin)")
	commit := fs.String("commit", "", "commit sha, or auto for git rev-parse HEAD")
	openapi := fs.String("openapi", "", "path of the OpenAPI file in the repo")
	refURL := fs.String("url", "", "url reference")
	task := fs.String("task", "", "task id")
	done := fs.Bool("done", false, "also mark --task as done")
	home := fs.String("home", config.Home(), "agentd state directory (local mode)")
	get := addConnFlags(fs, "RELAY_MACHINE_TOKEN")
	_ = fs.Parse(args)
	if *body == "-" {
		b, _ := io.ReadAll(io.LimitReader(os.Stdin, protocol.MaxBody+1))
		*body = strings.TrimSpace(string(b))
	}
	if *commit == "auto" {
		out, err := exec.Command("git", "rev-parse", "HEAD").Output()
		if err != nil {
			return fmt.Errorf("--commit auto: %w", err)
		}
		*commit = strings.TrimSpace(string(out))
	}
	if *done && *task == "" {
		return fmt.Errorf("--done needs --task")
	}
	if len(*body) > protocol.MaxBody {
		return fmt.Errorf("body exceeds %d bytes", protocol.MaxBody)
	}
	if bad, _ := protocol.FindSecret(*body); bad {
		return fmt.Errorf("refusing to send: the text looks like an API key, token or .env content")
	}
	dest := splitCSV(*to)
	ref := &protocol.Ref{Commit: *commit, Openapi: *openapi, URL: *refURL}
	if ref.Empty() {
		ref = nil
	}
	if err := protocol.ValidateSend(protocol.TypeNotify, dest, *body); err != nil {
		return err
	}
	// Direct mode: CI without an agentd.
	explicit := false
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "relay" || f.Name == "token" {
			explicit = true
		}
	})
	if explicit || os.Getenv("RELAY_MACHINE_TOKEN") != "" {
		c, err := get()
		if err != nil {
			return err
		}
		req := map[string]any{"to": dest, "body": *body, "ref": ref, "task": *task}
		if *done {
			req["task_status"] = "done"
		}
		b, err := c.do("POST", "/api/messages", req)
		if err == nil {
			pretty(b)
		}
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	var res json.RawMessage
	if err := localrpc.Call(ctx, *home, "channel.post", map[string]any{"to": dest, "body": *body, "ref": ref, "task": *task}, &res); err != nil {
		return err
	}
	pretty(res)
	if *done {
		var t json.RawMessage
		if err := localrpc.Call(ctx, *home, "task.update", map[string]any{"id": *task, "status": "done", "ref": ref}, &t); err != nil {
			return fmt.Errorf("message sent but task update failed: %w", err)
		}
	}
	return nil
}

func cmdTopic(args []string) error {
	if len(args) == 0 {
		return fmt.Errorf("topic new|list|show|reply|close")
	}
	sub, rest := args[0], args[1:]
	fs := flag.NewFlagSet("topic "+sub, flag.ExitOnError)
	switch sub {
	case "new":
		title := fs.String("title", "", "title")
		body := fs.String("body", "", "description")
		roles := fs.String("roles", "", "tagged roles, comma separated")
		after := fs.String("after", "", "order: role=dep1+dep2,role2=dep (default: all in parallel)")
		c, err := adminConn(fs, rest)
		if err != nil {
			return err
		}
		order := map[string][]string{}
		for _, part := range splitCSV(*after) {
			r, deps, ok := strings.Cut(part, "=")
			if !ok {
				return fmt.Errorf("--after wants role=dep+dep, got %q", part)
			}
			order[r] = strings.Split(deps, "+")
		}
		type tr struct {
			Role  string   `json:"role"`
			After []string `json:"after"`
		}
		var rs []tr
		for _, r := range splitCSV(*roles) {
			rs = append(rs, tr{Role: r, After: order[r]})
		}
		b, err := c.do("POST", "/api/topics", map[string]any{"title": *title, "body": *body, "roles": rs})
		if err == nil {
			pretty(b)
		}
		return err
	case "list":
		c, err := adminConn(fs, rest)
		if err != nil {
			return err
		}
		b, err := c.do("GET", "/api/topics", nil)
		if err != nil {
			return err
		}
		var ts []protocol.Topic
		_ = json.Unmarshal(b, &ts)
		for _, t := range ts {
			var st []string
			for _, k := range t.Tasks {
				st = append(st, k.OwnerRole+"="+k.Status)
			}
			fmt.Printf("%-12s %-7s %s [%s]\n", t.ID, t.Status, t.Title, strings.Join(st, " "))
		}
		return nil
	case "show", "close":
		if len(rest) == 0 || strings.HasPrefix(rest[0], "-") {
			return fmt.Errorf("topic %s ID", sub)
		}
		id := rest[0]
		c, err := adminConn(fs, rest[1:])
		if err != nil {
			return err
		}
		var b []byte
		if sub == "close" {
			b, err = c.do("PATCH", "/api/topics/"+url.PathEscape(id), map[string]string{"status": "closed"})
		} else {
			b, err = c.do("GET", "/api/topics/"+url.PathEscape(id), nil)
		}
		if err == nil {
			pretty(b)
		}
		return err
	case "reply":
		if len(rest) == 0 || strings.HasPrefix(rest[0], "-") {
			return fmt.Errorf("topic reply ID --body TEXT")
		}
		id := rest[0]
		body := fs.String("body", "", "text")
		to := fs.String("to", "", "roles (default: the roles that are waiting)")
		approve := fs.String("approve", "", "deploy_production: let that one role run the production deploy once")
		c, err := adminConn(fs, rest[1:])
		if err != nil {
			return err
		}
		b, err := c.do("POST", "/api/topics/"+url.PathEscape(id)+"/replies", map[string]any{"body": *body, "to": splitCSV(*to), "approve": *approve})
		if err == nil {
			pretty(b)
		}
		return err
	}
	return fmt.Errorf("unknown topic subcommand %q", sub)
}
