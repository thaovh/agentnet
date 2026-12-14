package web_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"

	"agentnet/internal/config"
	"agentnet/internal/hub"
	"agentnet/internal/protocol"
	"agentnet/internal/store"
	"agentnet/internal/web"
)

type env struct {
	t      *testing.T
	srv    *httptest.Server
	st     *store.Store
	h      *hub.Hub
	admin  string
	cancel context.CancelFunc
}

func newEnv(t *testing.T, mut func(*config.Relay)) *env {
	t.Helper()
	cfg := config.DefaultRelay()
	cfg.Server.Insecure = true
	cfg.Limits.RedeliverAfterSec = 1
	if mut != nil {
		mut(&cfg)
	}
	st, err := store.Open(filepath.Join(t.TempDir(), "r.db"))
	if err != nil {
		t.Fatal(err)
	}
	h := hub.New(st, cfg)
	ctx, cancel := context.WithCancel(context.Background())
	go h.Run(ctx)
	srv := httptest.NewServer(web.NewServer(h, st, cfg, false).Handler())
	adm, err := st.CreateChannel("shop")
	if err != nil {
		t.Fatal(err)
	}
	e := &env{t: t, srv: srv, st: st, h: h, admin: adm, cancel: cancel}
	t.Cleanup(func() { cancel(); srv.Close(); st.Close() })
	return e
}

func (e *env) api(method, path, token string, body any) (int, []byte) {
	var rd *bytes.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		rd = bytes.NewReader(b)
	} else {
		rd = bytes.NewReader(nil)
	}
	req, _ := http.NewRequest(method, e.srv.URL+path, rd)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		e.t.Fatal(err)
	}
	defer resp.Body.Close()
	var buf bytes.Buffer
	_, _ = buf.ReadFrom(resp.Body)
	return resp.StatusCode, buf.Bytes()
}

// join creates an invite and redeems it, returning the machine token.
func (e *env) join(role string) (id, token string) {
	code, b := e.api("POST", "/api/invites", e.admin, map[string]string{"role": role})
	if code != 200 {
		e.t.Fatalf("invite %s: %d %s", role, code, b)
	}
	var inv struct{ Code string }
	_ = json.Unmarshal(b, &inv)
	code, b = e.api("POST", "/api/join", "", map[string]string{"invite": inv.Code})
	if code != 200 {
		e.t.Fatalf("join %s: %d %s", role, code, b)
	}
	var j struct {
		MachineID string `json:"machine_id"`
		Token     string `json:"token"`
	}
	_ = json.Unmarshal(b, &j)
	return j.MachineID, j.Token
}

type client struct {
	t      *testing.T
	ws     *websocket.Conn
	frames chan protocol.Frame
	closed chan error
}

func (e *env) dial(token string) (*client, error) {
	ctx, c := context.WithTimeout(context.Background(), 5*time.Second)
	defer c()
	ws, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(e.srv.URL, "http")+"/ws", &websocket.DialOptions{
		Subprotocols: []string{protocol.Subprotocol},
		HTTPHeader:   http.Header{"Authorization": {"Bearer " + token}},
	})
	if err != nil {
		return nil, err
	}
	cl := &client{t: e.t, ws: ws, frames: make(chan protocol.Frame, 256), closed: make(chan error, 1)}
	go func() { // a dedicated reader: cancelling a read context would kill the socket
		for {
			_, b, err := ws.Read(context.Background())
			if err != nil {
				cl.closed <- err
				return
			}
			var f protocol.Frame
			_ = json.Unmarshal(b, &f)
			cl.frames <- f
		}
	}()
	return cl, nil
}

func (c *client) write(f protocol.Frame) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := c.ws.Write(ctx, websocket.MessageText, f.Marshal()); err != nil {
		c.t.Fatal(err)
	}
}

var errTimeout = context.DeadlineExceeded

func (c *client) read(d time.Duration) (protocol.Frame, error) {
	select {
	case f := <-c.frames:
		return f, nil
	case err := <-c.closed:
		c.closed <- err
		return protocol.Frame{}, err
	case <-time.After(d):
		return protocol.Frame{}, errTimeout
	}
}

// expect reads frames until one of type typ arrives.
func (c *client) expect(typ string) protocol.Frame {
	c.t.Helper()
	deadline := time.Now().Add(6 * time.Second)
	for time.Now().Before(deadline) {
		f, err := c.read(time.Until(deadline))
		if err != nil {
			c.t.Fatalf("waiting for %s: %v", typ, err)
		}
		if f.Type == typ {
			return f
		}
	}
	c.t.Fatalf("timeout waiting for %s", typ)
	return protocol.Frame{}
}

// none fails if a frame of type typ arrives within d.
func (c *client) none(d time.Duration, typ string) {
	c.t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		f, err := c.read(time.Until(deadline))
		if err != nil {
			return
		}
		if f.Type == typ {
			c.t.Fatalf("unexpected %s frame: %+v", typ, f.Envelope)
		}
	}
}

func (c *client) drain() {
	for {
		select {
		case <-c.frames:
		case <-time.After(150 * time.Millisecond):
			return
		}
	}
}

func (e *env) connect(role string) (*client, string) {
	id, tok := e.join(role)
	return e.reconnect(tok), id
}

func (e *env) reconnect(tok string) *client {
	c, err := e.dial(tok)
	if err != nil {
		e.t.Fatal(err)
	}
	c.expect("hello")
	c.write(protocol.Frame{Type: "register", Sessions: []protocol.Session{{Name: "inbox", SessionID: "sess-secret", Status: "idle"}}})
	c.expect("ready")
	return c
}

func (c *client) send(to []string, typ, body string, mut func(*protocol.Frame)) protocol.Frame {
	f := protocol.Frame{Type: "send", ReqID: "r" + body, To: to, MsgType: typ, Body: body}
	if mut != nil {
		mut(&f)
	}
	c.write(f)
	for {
		r, err := c.read(5 * time.Second)
		if err != nil {
			c.t.Fatal(err)
		}
		if r.ReqID == f.ReqID && (r.Type == "send_ok" || r.Type == "error") {
			return r
		}
	}
}

func TestRoutingOnlyAddressedMachineReceives(t *testing.T) {
	e := newEnv(t, nil)
	a, _ := e.connect("backend")
	b, _ := e.connect("app")
	c, _ := e.connect("web")
	r := a.send([]string{"app"}, "notify", "API /orders deployed", func(f *protocol.Frame) { f.Ref = &protocol.Ref{Commit: "a1b2c3"} })
	if r.Type != "send_ok" {
		t.Fatalf("%+v", r)
	}
	d := b.expect("deliver")
	if d.Envelope.From != "backend" || d.Envelope.Body != "API /orders deployed" || d.Envelope.Ref.Commit != "a1b2c3" || d.Envelope.Channel != "shop" {
		t.Fatalf("%+v", d.Envelope)
	}
	c.none(500*time.Millisecond, "deliver")
	// broadcast reaches everyone but the sender
	a.send([]string{"*"}, "notify", "hello all", nil)
	b.expect("deliver")
	c.expect("deliver")
	a.none(300*time.Millisecond, "deliver")
}

func TestFromIsAssignedByRelay(t *testing.T) {
	e := newEnv(t, nil)
	a, _ := e.connect("backend")
	b, _ := e.connect("app")
	a.write(protocol.Frame{Type: "send", ReqID: "x", To: []string{"app"}, MsgType: "notify", Body: "spoof", Role: "admin"})
	d := b.expect("deliver")
	if d.Envelope.From != "backend" {
		t.Fatalf("from must come from token, got %s", d.Envelope.From)
	}
}

func TestUnknownRoleAndSecretRejected(t *testing.T) {
	e := newEnv(t, nil)
	a, _ := e.connect("backend")
	if r := a.send([]string{"ghost"}, "notify", "hi", nil); r.Code != protocol.ErrUnknownRole {
		t.Fatalf("%+v", r)
	}
	if r := a.send([]string{"*"}, "notify", "ANTHROPIC_API_KEY=sk-ant-abcdefghijklmnopqrstuvwx", nil); r.Code != protocol.ErrSecret {
		t.Fatalf("%+v", r)
	}
}

func mustChannelID(t *testing.T, e *env) string {
	ch, err := e.st.ChannelByAdminToken(e.admin)
	if err != nil {
		t.Fatal(err)
	}
	return ch.ID
}

func TestBacklogDeliveredOnReconnectAndRedeliveredUntilAck(t *testing.T) {
	e := newEnv(t, nil)
	a, _ := e.connect("backend")
	_, appTok := e.join("app") // app has a token but never connected yet
	if r := a.send([]string{"app"}, "notify", "m1", nil); r.Type != "send_ok" {
		t.Fatal(r)
	}
	a.send([]string{"app"}, "notify", "m2", nil)
	app := e.reconnect(appTok)
	d1 := app.expect("deliver")
	d2 := app.expect("deliver")
	if d1.Envelope.Body != "m1" || d2.Envelope.Body != "m2" || d1.Envelope.ID >= d2.Envelope.ID {
		t.Fatalf("order: %+v %+v", d1.Envelope, d2.Envelope)
	}
	// no ack: relay must resend (redeliver_after_sec=1)
	re := app.expect("deliver")
	if re.Envelope.ID != d1.Envelope.ID && re.Envelope.ID != d2.Envelope.ID {
		t.Fatal("unexpected redelivery")
	}
	app.write(protocol.Frame{Type: "ack", MessageID: d1.Envelope.ID})
	app.write(protocol.Frame{Type: "ack", MessageID: d2.Envelope.ID})
	time.Sleep(200 * time.Millisecond)
	app.drain() // the second unacked message may already have been resent
	app.none(2500*time.Millisecond, "deliver")
	// reconnect: acked messages are not replayed
	app.ws.Close(websocket.StatusNormalClosure, "")
	time.Sleep(100 * time.Millisecond)
	app2 := e.reconnect(appTok)
	app2.none(500*time.Millisecond, "deliver")
}

func TestClientMsgIDDedupe(t *testing.T) {
	e := newEnv(t, nil)
	a, _ := e.connect("backend")
	b, _ := e.connect("app")
	r1 := a.send([]string{"app"}, "notify", "once", func(f *protocol.Frame) { f.ClientMsgID = "c-1"; f.ReqID = "q1" })
	r2 := a.send([]string{"app"}, "notify", "once", func(f *protocol.Frame) { f.ClientMsgID = "c-1"; f.ReqID = "q2" })
	if r1.MessageID != r2.MessageID {
		t.Fatalf("dedupe failed %s %s", r1.MessageID, r2.MessageID)
	}
	b.expect("deliver")
	b.write(protocol.Frame{Type: "ack", MessageID: r1.MessageID})
	b.none(1500*time.Millisecond, "deliver")
}

func TestSameTokenReplacesOldConnection(t *testing.T) {
	e := newEnv(t, nil)
	_, tok := e.join("app")
	c1 := e.reconnect(tok)
	_ = e.reconnect(tok)
	_, err := c1.read(3 * time.Second)
	if websocket.CloseStatus(err) != protocol.CloseReplaced {
		t.Fatalf("want close 4409, got %v", err)
	}
}

func TestBadTokenAndRevoke(t *testing.T) {
	e := newEnv(t, nil)
	c, err := e.dial("mt_nope")
	if err != nil {
		t.Fatal(err)
	}
	_, err = c.read(3 * time.Second)
	if websocket.CloseStatus(err) != protocol.CloseUnauthorized {
		t.Fatalf("want 4401 got %v", err)
	}
	id, tok := e.join("app")
	c2 := e.reconnect(tok)
	if code, _ := e.api("DELETE", "/api/machines/"+id, e.admin, nil); code != 204 {
		t.Fatal(code)
	}
	_, err = c2.read(3 * time.Second)
	if websocket.CloseStatus(err) != protocol.CloseUnauthorized {
		t.Fatalf("revoked machine must be closed with 4401, got %v", err)
	}
	if c3, err := e.dial(tok); err == nil {
		if _, err := c3.read(3 * time.Second); websocket.CloseStatus(err) != protocol.CloseUnauthorized {
			t.Fatalf("revoked token must not reconnect: %v", err)
		}
	}
}

func TestInviteIsSingleUseAndRoleUnique(t *testing.T) {
	e := newEnv(t, nil)
	code, b := e.api("POST", "/api/invites", e.admin, map[string]string{"role": "app"})
	var inv struct{ Code string }
	_ = json.Unmarshal(b, &inv)
	if code != 200 {
		t.Fatal(code)
	}
	if c, _ := e.api("POST", "/api/join", "", map[string]string{"invite": inv.Code}); c != 200 {
		t.Fatal(c)
	}
	if c, _ := e.api("POST", "/api/join", "", map[string]string{"invite": inv.Code}); c != 400 {
		t.Fatalf("reused invite must fail, got %d", c)
	}
	if c, _ := e.api("POST", "/api/invites", e.admin, map[string]string{"role": "app"}); c != 409 {
		t.Fatalf("second machine for same role must conflict, got %d", c)
	}
	if c, _ := e.api("POST", "/api/invites", "wrong", map[string]string{"role": "x"}); c != 401 {
		t.Fatal(c)
	}
}

func TestHopsAndAskLimitAndAnswerFlow(t *testing.T) {
	e := newEnv(t, func(c *config.Relay) { c.Limits.MaxHops = 2; c.Limits.MaxAsksPerTask = 2 })
	a, _ := e.connect("backend")
	b, _ := e.connect("app")
	r := a.send([]string{"app"}, "ask", "what?", func(f *protocol.Frame) { f.Task = "T1" })
	if r.Type != "send_ok" {
		t.Fatal(r)
	}
	q := b.expect("deliver")
	// answer must reference the question, and only the addressee may answer
	if r := a.send(nil, "answer", "self", func(f *protocol.Frame) { f.ReplyTo = q.Envelope.ID }); r.Code != protocol.ErrInvalid {
		t.Fatalf("asker must not answer own question: %+v", r)
	}
	ans := b.send(nil, "answer", "42", func(f *protocol.Frame) { f.ReplyTo = q.Envelope.ID })
	if ans.Type != "send_ok" {
		t.Fatal(ans)
	}
	got := a.expect("deliver")
	if got.Envelope.Type != "answer" || got.Envelope.Body != "42" || *got.Envelope.ReplyTo != q.Envelope.ID || got.Envelope.Hops != 1 {
		t.Fatalf("%+v", got.Envelope)
	}
	// hops: a message triggered at hops=2 would be 3 > 2
	if r := a.send([]string{"app"}, "notify", "deep", func(f *protocol.Frame) { f.Hops = 3 }); r.Code != protocol.ErrHopsExceeded {
		t.Fatalf("%+v", r)
	}
	a.send([]string{"app"}, "ask", "q2", func(f *protocol.Frame) { f.Task = "T1" })
	if r := a.send([]string{"app"}, "ask", "q3", func(f *protocol.Frame) { f.Task = "T1" }); r.Code != protocol.ErrAskLimit {
		t.Fatalf("%+v", r)
	}
}

func TestAskExpiresAndAskerIsTold(t *testing.T) {
	e := newEnv(t, nil)
	a, _ := e.connect("backend")
	e.connect("app")
	r := a.send([]string{"app"}, "ask", "anyone?", func(f *protocol.Frame) { f.TimeoutSec = 1 })
	if r.Type != "send_ok" {
		t.Fatal(r)
	}
	ex := a.expect("ask_expired")
	if ex.MessageID != r.MessageID {
		t.Fatalf("%+v", ex)
	}
}

func TestRateLimit(t *testing.T) {
	e := newEnv(t, func(c *config.Relay) { c.Limits.MessagesPerMinute = 3 })
	a, _ := e.connect("backend")
	e.connect("app")
	var last protocol.Frame
	for i := 0; i < 5; i++ {
		last = a.send([]string{"app"}, "notify", "m"+string(rune('a'+i)), nil)
	}
	if last.Code != protocol.ErrRateLimited {
		t.Fatalf("%+v", last)
	}
}

func TestSessionIDsNeverLeaveTheRelay(t *testing.T) {
	e := newEnv(t, nil)
	a, _ := e.connect("backend")
	b, _ := e.connect("app")
	a.write(protocol.Frame{Type: "peers", ReqID: "p"})
	pr := a.expect("peers_result")
	raw, _ := json.Marshal(pr)
	if strings.Contains(string(raw), "sess-secret") {
		t.Fatalf("peers leaked a session id: %s", raw)
	}
	a.send([]string{"app"}, "notify", "x", nil)
	d := b.expect("deliver")
	raw, _ = json.Marshal(d)
	if strings.Contains(string(raw), "sess-secret") {
		t.Fatal("deliver leaked a session id")
	}
	_, hb := e.api("GET", "/api/messages", e.admin, nil)
	if strings.Contains(string(hb), "sess-secret") {
		t.Fatal("history leaked a session id")
	}
}

func TestTaskChainUnlocksInOrderAndFailureBlocks(t *testing.T) {
	e := newEnv(t, nil)
	be, _ := e.connect("backend")
	app, _ := e.connect("app")
	web2, _ := e.connect("web")
	mk := func(id, owner string, deps ...string) {
		c, b := e.api("POST", "/api/tasks", e.admin, protocol.Task{ID: id, Title: "task " + id, OwnerRole: owner, DependsOn: deps})
		if c != 201 {
			t.Fatalf("create %s: %d %s", id, c, b)
		}
	}
	mk("T1", "backend")
	mk("T2", "app", "T1")
	mk("T3", "web", "T2")
	// only backend is woken
	r1 := be.expect("deliver")
	if r1.Envelope.Type != "task_ready" || r1.Envelope.Task != "T1" || r1.Envelope.From != "relay" {
		t.Fatalf("%+v", r1.Envelope)
	}
	app.none(300*time.Millisecond, "deliver")
	upd := func(c *client, id, st string) protocol.Frame {
		c.write(protocol.Frame{Type: "task_update", ReqID: "u" + id + st, TaskID: id, Status: st})
		for {
			f, err := c.read(5 * time.Second)
			if err != nil {
				t.Fatal(err)
			}
			if f.ReqID == "u"+id+st {
				return f
			}
		}
	}
	// wrong owner and bad transitions
	if f := upd(app, "T1", "done"); f.Code != protocol.ErrTaskNotOwned {
		t.Fatalf("%+v", f)
	}
	if f := upd(app, "T2", "done"); f.Code != protocol.ErrBadTransition {
		t.Fatalf("blocked->done must be rejected: %+v", f)
	}
	if f := upd(be, "T1", "in_progress"); f.Type != "task_changed" {
		t.Fatalf("%+v", f)
	}
	if f := upd(be, "T1", "done"); f.Type != "task_changed" || f.Changed.Status != "done" {
		t.Fatalf("%+v", f)
	}
	r2 := app.expect("deliver")
	if r2.Envelope.Type != "task_ready" || r2.Envelope.Task != "T2" || !strings.Contains(r2.Envelope.Body, "T1") {
		t.Fatalf("%+v", r2.Envelope)
	}
	web2.none(300*time.Millisecond, "deliver")
	// T2 fails: T3 must stay blocked
	upd(app, "T2", "in_progress")
	if f := upd(app, "T2", "failed"); f.Changed.Status != "failed" {
		t.Fatal(f)
	}
	web2.none(500*time.Millisecond, "deliver")
	_, b := e.api("GET", "/api/tasks", e.admin, nil)
	var ts []protocol.Task
	_ = json.Unmarshal(b, &ts)
	if ts[2].ID != "T3" || ts[2].Status != "blocked" {
		t.Fatalf("T3 must stay blocked: %+v", ts)
	}
}

func TestTaskCycleAndPriorityOrder(t *testing.T) {
	e := newEnv(t, nil)
	e.api("POST", "/api/tasks", e.admin, protocol.Task{ID: "A", Title: "a", OwnerRole: "backend"})
	e.api("POST", "/api/tasks", e.admin, protocol.Task{ID: "B", Title: "b", OwnerRole: "backend", DependsOn: []string{"A"}})
	if c, _ := e.api("PATCH", "/api/tasks/A", e.admin, map[string]any{"depends_on": []string{"B"}}); c != 409 {
		t.Fatalf("cycle must be 409, got %d", c)
	}
	if c, _ := e.api("POST", "/api/tasks", e.admin, protocol.Task{ID: "C", Title: "c", OwnerRole: "backend", DependsOn: []string{"nope"}}); c != 400 {
		t.Fatalf("unknown dep must be 400, got %d", c)
	}
	// two tasks unlocked by A: higher priority is announced first
	e.api("POST", "/api/tasks", e.admin, protocol.Task{ID: "L", Title: "low", OwnerRole: "backend", DependsOn: []string{"A"}, Priority: 1})
	e.api("POST", "/api/tasks", e.admin, protocol.Task{ID: "H", Title: "high", OwnerRole: "backend", DependsOn: []string{"A"}, Priority: 9})
	be, _ := e.connect("backend")
	first := be.expect("deliver") // A ready (undelivered because role had no machine)
	if first.Envelope.Task != "A" {
		t.Fatalf("%+v", first.Envelope)
	}
	be.write(protocol.Frame{Type: "task_update", ReqID: "1", TaskID: "A", Status: "done"})
	var order []string
	for len(order) < 3 {
		f := be.expect("deliver")
		order = append(order, f.Envelope.Task)
	}
	if order[0] != "H" {
		t.Fatalf("priority order wrong: %v", order)
	}
}

func TestHTTPPostMarksTaskDone(t *testing.T) {
	e := newEnv(t, nil)
	_, beTok := e.join("backend")
	app, _ := e.connect("app")
	e.api("POST", "/api/tasks", e.admin, protocol.Task{ID: "T1", Title: "deploy", OwnerRole: "backend"})
	e.api("POST", "/api/tasks", e.admin, protocol.Task{ID: "T2", Title: "screen", OwnerRole: "app", DependsOn: []string{"T1"}})
	code, b := e.api("POST", "/api/messages", beTok, map[string]any{"to": []string{"app"}, "body": "staging deployed", "task": "T1", "task_status": "done",
		"ref": protocol.Ref{Commit: "a1b2c3", Openapi: "docs/api.yaml"}})
	if code != 200 {
		t.Fatalf("%d %s", code, b)
	}
	n := app.expect("deliver")
	if n.Envelope.Type != "notify" || n.Envelope.Ref.Openapi != "docs/api.yaml" {
		t.Fatalf("%+v", n.Envelope)
	}
	r := app.expect("deliver")
	if r.Envelope.Type != "task_ready" || r.Envelope.Task != "T2" {
		t.Fatalf("%+v", r.Envelope)
	}
	if code, _ := e.api("POST", "/api/messages", "bad", map[string]any{"to": []string{"app"}, "body": "x"}); code != 401 {
		t.Fatal(code)
	}
	if code, _ := e.api("POST", "/api/messages", beTok, map[string]any{"to": []string{"app"}, "body": "q", "msg_type": "ask"}); code != 400 {
		t.Fatal("asks over HTTP must be refused", code)
	}
}

func TestDashboardLoginCSRFAndFragment(t *testing.T) {
	e := newEnv(t, nil)
	e.api("POST", "/api/tasks", e.admin, protocol.Task{ID: "T1", Title: "deploy", OwnerRole: "backend"})
	jar := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	resp, _ := jar.Post(e.srv.URL+"/dashboard/login", "application/x-www-form-urlencoded", strings.NewReader("token=wrong"))
	if resp.StatusCode != 401 {
		t.Fatalf("bad login must be 401, got %d", resp.StatusCode)
	}
	resp, _ = jar.Post(e.srv.URL+"/dashboard/login", "application/x-www-form-urlencoded", strings.NewReader("token="+e.admin))
	if resp.StatusCode != 303 || len(resp.Cookies()) == 0 {
		t.Fatalf("login: %d", resp.StatusCode)
	}
	ck := resp.Cookies()[0]
	if !ck.HttpOnly || ck.SameSite != http.SameSiteStrictMode {
		t.Fatal("cookie must be HttpOnly + SameSite=Strict")
	}
	get := func(path string) (int, string) {
		req, _ := http.NewRequest("GET", e.srv.URL+path, nil)
		req.AddCookie(ck)
		r, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer r.Body.Close()
		var buf bytes.Buffer
		buf.ReadFrom(r.Body)
		return r.StatusCode, buf.String()
	}
	code, body := get("/dashboard/fragment")
	if code != 200 || !strings.Contains(body, "T1") || !strings.Contains(body, "offline") {
		t.Fatalf("%d %s", code, body)
	}
	if c, _ := http.Get(e.srv.URL + "/dashboard/fragment"); c.StatusCode != 401 {
		t.Fatal("fragment needs a session")
	}
	// POST without csrf is refused
	req, _ := http.NewRequest("POST", e.srv.URL+"/dashboard/task/T1", strings.NewReader("depends_on=&deps_present=1"))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.AddCookie(ck)
	r, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	if r.StatusCode != 403 {
		t.Fatalf("missing csrf must be 403, got %d", r.StatusCode)
	}
}

// ---- regression tests for the security audit ----

func TestLargeBacklogDoesNotKillTheConnection(t *testing.T) {
	e := newEnv(t, func(c *config.Relay) { c.Limits.MessagesPerMinute = 100000 })
	a, _ := e.connect("backend")
	_, appTok := e.join("app") // offline
	const n = 700              // more than the 512-frame send buffer
	for i := 0; i < n; i++ {
		if r := a.send([]string{"app"}, "notify", fmt.Sprintf("m%04d", i), nil); r.Type != "send_ok" {
			t.Fatal(r)
		}
	}
	app := e.reconnect(appTok)
	seen := map[string]bool{}
	deadline := time.Now().Add(40 * time.Second)
	for len(seen) < n && time.Now().Before(deadline) {
		f, err := app.read(5 * time.Second)
		if err != nil {
			t.Fatalf("connection must survive a big backlog (got %d/%d): %v", len(seen), n, err)
		}
		if f.Type == "deliver" {
			seen[f.Envelope.ID] = true
			app.write(protocol.Frame{Type: "ack", MessageID: f.Envelope.ID})
		}
	}
	if len(seen) != n {
		t.Fatalf("delivered %d of %d", len(seen), n)
	}
}

func TestTokenGuessLimiterBlocksEvenCorrectTokenAfterFailures(t *testing.T) {
	e := newEnv(t, nil)
	for i := 0; i < 10; i++ {
		if c, _ := e.api("GET", "/api/tasks", "at_wrong", nil); c != 401 {
			t.Fatalf("want 401, got %d", c)
		}
	}
	if c, _ := e.api("GET", "/api/tasks", e.admin, nil); c != 429 {
		t.Fatalf("after 10 failures even the right token is refused (bounded guess rate), got %d", c)
	}
}

func TestRefAndNoteSecretsAreRefused(t *testing.T) {
	e := newEnv(t, nil)
	a, _ := e.connect("backend")
	e.connect("app")
	r := a.send([]string{"app"}, "notify", "see ref", func(f *protocol.Frame) {
		f.Ref = &protocol.Ref{URL: "https://x/?k=sk-ant-abcdefghijklmnopqrstuvwx"}
	})
	if r.Code != protocol.ErrSecret {
		t.Fatalf("secret in ref must be refused: %+v", r)
	}
	r = a.send([]string{"app"}, "notify", "see ref", func(f *protocol.Frame) {
		f.Ref = &protocol.Ref{Commit: strings.Repeat("a", 600)}
	})
	if r.Type != "error" {
		t.Fatalf("oversized ref must be refused: %+v", r)
	}
}

func TestDashboardSessionDiesWhenAdminTokenIsReset(t *testing.T) {
	e := newEnv(t, nil)
	cl := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	resp, err := cl.Post(e.srv.URL+"/dashboard/login", "application/x-www-form-urlencoded", strings.NewReader("token="+e.admin))
	if err != nil || resp.StatusCode != 303 {
		t.Fatal(err, resp)
	}
	ck := resp.Cookies()[0]
	get := func() int {
		req, _ := http.NewRequest("GET", e.srv.URL+"/dashboard/fragment", nil)
		req.AddCookie(ck)
		r, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		r.Body.Close()
		return r.StatusCode
	}
	if get() != 200 {
		t.Fatal("session should work")
	}
	if _, err := e.st.ResetAdminToken("shop"); err != nil {
		t.Fatal(err)
	}
	if get() != 401 {
		t.Fatal("a reset of the admin token must end existing dashboard sessions")
	}
}

func TestRevokedBetweenAuthAndPublishIsClosed(t *testing.T) {
	// Revoke in the store only (no Disconnect), the way a revoke that raced the
	// handshake would look: the connection must not stay usable.
	e := newEnv(t, nil)
	id, tok := e.join("app")
	c, err := e.dial(tok)
	if err != nil {
		t.Fatal(err)
	}
	c.expect("hello")
	if err := e.st.Revoke(mustChannelID(t, e), id); err != nil {
		t.Fatal(err)
	}
	c.write(protocol.Frame{Type: "register"})
	if _, err := c.read(5 * time.Second); websocket.CloseStatus(err) != protocol.CloseUnauthorized {
		// ready may arrive first; the close must follow
		if _, err := c.read(5 * time.Second); websocket.CloseStatus(err) != protocol.CloseUnauthorized {
			t.Fatalf("revoked machine must be closed with 4401, got %v", err)
		}
	}
}

func TestAskCapIsPerSenderRole(t *testing.T) {
	e := newEnv(t, func(c *config.Relay) { c.Limits.MaxAsksPerTask = 2; c.Limits.MessagesPerMinute = 1000 })
	a, _ := e.connect("backend")
	b, _ := e.connect("app")
	e.connect("web")
	ask := func(c *client, to string) string {
		return c.send([]string{to}, "ask", "q?", func(f *protocol.Frame) { f.Task = "T9" }).Type
	}
	if ask(a, "web") != "send_ok" || ask(a, "web") != "send_ok" {
		t.Fatal("first two asks must pass")
	}
	if ask(a, "web") != "error" {
		t.Fatal("the third ask of the same role must hit the cap")
	}
	if ask(b, "web") != "send_ok" {
		t.Fatal("another role must not be locked out by someone else's asks")
	}
}
