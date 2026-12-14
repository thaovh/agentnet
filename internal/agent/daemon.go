package agent

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/coder/websocket"

	"agentnet/internal/config"
	"agentnet/internal/localrpc"
	"agentnet/internal/protocol"
	"agentnet/internal/runner"
)

type askResult struct {
	Status string        `json:"status"` // answered | expired
	Answer string        `json:"answer,omitempty"`
	Ref    *protocol.Ref `json:"ref,omitempty"`
}

type sessState struct {
	status string // idle | running | throttled | error
	note   string
}

type Daemon struct {
	Cfg     config.Agentd
	Home    string
	db      *sql.DB
	log     *log.Logger
	logFile *os.File

	// taskList asks the relay for the board; tests may replace it.
	taskList func(context.Context) ([]protocol.Task, error)

	// Run is how a wake-up executes the CLI; tests may replace it.
	Run func(context.Context, runner.Opts) (*runner.Result, error)

	mu       sync.Mutex
	wmu      sync.Mutex
	ws       *websocket.Conn
	online   bool
	connDone chan struct{}
	reqs     map[string]*pending
	reqSeq   int
	waiters  map[string]chan askResult
	sess     map[string]*sessState
	kicks    map[string]chan struct{}
}

func New(home string, cfg config.Agentd) (*Daemon, error) {
	// Everything handed to the CLI (cwd differs!) must be absolute.
	home, err := filepath.Abs(home)
	if err != nil {
		return nil, err
	}
	if cfg.Runner.Workdir != "" {
		if cfg.Runner.Workdir, err = filepath.Abs(cfg.Runner.Workdir); err != nil {
			return nil, err
		}
	}
	if err := os.MkdirAll(home, 0o700); err != nil {
		return nil, err
	}
	_ = os.Chmod(home, 0o700)
	db, err := openLocal(home)
	if err != nil {
		return nil, err
	}
	lf, err := os.OpenFile(filepath.Join(home, "agentd.log"), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	var w io.Writer = os.Stderr
	if err == nil {
		w = io.MultiWriter(os.Stderr, lf)
	} else {
		lf = nil
	}
	d := &Daemon{Cfg: cfg, Home: home, db: db, logFile: lf, log: log.New(w, "agentd: ", log.LstdFlags),
		reqs: map[string]*pending{}, waiters: map[string]chan askResult{}, sess: map[string]*sessState{}, kicks: map[string]chan struct{}{}}
	d.Run = runner.Run
	hasInbox := false
	for _, s := range cfg.Session {
		hasInbox = hasInbox || s.Name == protocol.DefaultSess
	}
	if !hasInbox { // the default mailbox always exists
		d.Cfg.Session = append([]config.Session{{Name: protocol.DefaultSess}}, d.Cfg.Session...)
	}
	for _, s := range d.Cfg.Session {
		d.sess[s.Name] = &sessState{status: "idle"}
		d.kicks[s.Name] = make(chan struct{}, 1)
	}
	return d, nil
}

// Close releases the database and the log file. Windows cannot delete a directory
// that still holds an open file.
func (d *Daemon) Close() {
	d.db.Close()
	if d.logFile != nil {
		d.logFile.Close()
	}
}

// Serve runs until ctx ends or the relay permanently refuses us.
func (d *Daemon) Serve(ctx context.Context) error {
	ln, err := localrpc.Listen(d.Home)
	if err != nil {
		return fmt.Errorf("local socket: %w", err)
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go localrpc.Serve(ctx, ln, d.handle)
	go d.pruneLoop(ctx)
	for name := range d.kicks {
		go d.worker(ctx, name)
		d.kick(name) // anything left from a previous run
	}
	return d.relayLoop(ctx)
}

func (d *Daemon) sessionList() []protocol.Session {
	d.mu.Lock()
	defer d.mu.Unlock()
	var out []protocol.Session
	for _, s := range d.Cfg.Session {
		st := d.sess[s.Name]
		out = append(out, protocol.Session{Name: s.Name, SessionID: d.sessionID(s.Name), Status: st.status})
	}
	return out
}

func (d *Daemon) setStatus(name, status, note string) {
	d.mu.Lock()
	st := d.sess[name]
	changed := st.status != status
	st.status, st.note = status, note
	d.mu.Unlock()
	if changed {
		go d.pushSessions(context.Background())
	}
}

func (d *Daemon) kick(name string) {
	select {
	case d.kicks[name] <- struct{}{}:
	default:
	}
}

// sessionFor picks the local session an envelope is addressed to.
func (d *Daemon) sessionFor(env protocol.Envelope) []string {
	seen := map[string]bool{}
	var out []string
	for _, a := range env.To {
		role, sess, err := protocol.ParseAddress(a)
		if err != nil || (role != d.Cfg.Machine.Role && role != "*") {
			continue
		}
		if role == "*" {
			sess = protocol.DefaultSess
		}
		if _, ok := d.kicks[sess]; !ok {
			sess = protocol.DefaultSess
		}
		if !seen[sess] {
			seen[sess] = true
			out = append(out, sess)
		}
	}
	if len(out) == 0 {
		out = []string{protocol.DefaultSess}
	}
	return out
}

func (d *Daemon) onDeliver(ctx context.Context, ws *websocket.Conn, env protocol.Envelope) {
	ack := func() { _ = d.writeFrame(ctx, ws, protocol.Frame{Type: "ack", MessageID: env.ID}) }
	// An answer to a question a local tool call is waiting on goes straight back to it.
	if env.Type == protocol.TypeAnswer && env.ReplyTo != nil && d.resolveAsk(*env.ReplyTo, askResult{Status: "answered", Answer: env.Body, Ref: env.Ref}) {
		ack()
		return
	}
	var stored bool
	for _, s := range d.sessionFor(env) {
		ok, err := d.storeIncoming(env, s)
		if err != nil {
			d.log.Printf("cannot store message %s: %v (not acking)", env.ID, err)
			return // no ack: the relay will resend
		}
		if ok {
			stored = true
			d.kick(s)
		}
	}
	_ = stored
	ack() // only after the row is on disk (or was already there)
}

func (d *Daemon) resolveAsk(id string, r askResult) bool {
	d.mu.Lock()
	ch := d.waiters[id]
	delete(d.waiters, id)
	d.mu.Unlock()
	if ch == nil {
		return false
	}
	ch <- r
	return true
}

func randID() string {
	b := make([]byte, 12)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

// ---- local RPC ----

type sendParams struct {
	To       []string      `json:"to"`
	Body     string        `json:"body"`
	Question string        `json:"question"`
	Ref      *protocol.Ref `json:"ref"`
	Task     string        `json:"task"`
	Hops     int           `json:"hops"`
	Timeout  int           `json:"timeout_sec"`
	ReplyTo  string        `json:"reply_to"`
	Limit    int           `json:"limit"`
	Session  string        `json:"session"`
	ID       string        `json:"id"`
	Status   string        `json:"status"`
	Note     string        `json:"note"`
	Topic    string        `json:"topic"`
}

func rpcErr(code int, f string, a ...any) *localrpc.RPCError {
	return &localrpc.RPCError{Code: code, Message: fmt.Sprintf(f, a...)}
}

func relayErr(f protocol.Frame) *localrpc.RPCError {
	code := localrpc.ErrGeneric
	switch f.Code {
	case protocol.ErrHopsExceeded, protocol.ErrRateLimited, protocol.ErrAskLimit:
		code = localrpc.ErrLimit
	}
	return rpcErr(code, "%s: %s", f.Code, f.Message)
}

func (d *Daemon) handle(ctx context.Context, method string, raw json.RawMessage) (any, *localrpc.RPCError) {
	var p sendParams
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &p); err != nil {
			return nil, rpcErr(-32602, "invalid params: %v", err)
		}
	}
	switch method {
	case "channel.post":
		return d.rpcSend(ctx, protocol.TypeNotify, p, p.Body)
	case "channel.answer":
		if p.ReplyTo == "" {
			return nil, rpcErr(-32602, "reply_to is required")
		}
		return d.rpcSend(ctx, protocol.TypeAnswer, p, p.Body)
	case "channel.ask":
		return d.rpcAsk(ctx, p)
	case "channel.inbox":
		return d.rpcInbox(p.Limit, p.Session)
	case "channel.peers":
		r, err := d.request(ctx, protocol.Frame{Type: "peers"}, nil)
		if err != nil {
			return nil, d.offlineErr(err)
		}
		if r.Type == "error" {
			return nil, relayErr(r)
		}
		return map[string]any{"peers": r.Peers}, nil
	case "task.list":
		r, err := d.request(ctx, protocol.Frame{Type: "task_list"}, nil)
		if err != nil {
			return nil, d.offlineErr(err)
		}
		if r.Type == "error" {
			return nil, relayErr(r)
		}
		return map[string]any{"tasks": r.Tasks}, nil
	case "task.update":
		if bad, _ := protocol.FindSecret(p.Note); bad {
			return nil, rpcErr(localrpc.ErrGeneric, "refusing to send: the note looks like it contains a secret")
		}
		if err := protocol.CheckRef(p.Ref); err != nil {
			return nil, rpcErr(localrpc.ErrGeneric, "refusing to send: %v", err)
		}
		r, err := d.request(ctx, protocol.Frame{Type: "task_update", TaskID: p.ID, Status: p.Status, Note: p.Note, Ref: p.Ref}, nil)
		if err != nil {
			return nil, d.offlineErr(err)
		}
		if r.Type == "error" {
			return nil, relayErr(r)
		}
		return r.Changed, nil
	case "topic.read":
		if !protocol.ValidTaskID(p.Topic) {
			return nil, rpcErr(-32602, "topic is required")
		}
		r, err := d.request(ctx, protocol.Frame{Type: "topic_read", Topic: p.Topic}, nil)
		if err != nil {
			return nil, d.offlineErr(err)
		}
		if r.Type == "error" {
			return nil, relayErr(r)
		}
		return r.TopicInfo, nil
	case "topic.post", "topic.ask":
		if !protocol.ValidTaskID(p.Topic) {
			return nil, rpcErr(-32602, "topic is required")
		}
		if len(p.Body) == 0 || len(p.Body) > protocol.MaxBody {
			return nil, rpcErr(-32602, "body must be 1 to %d bytes", protocol.MaxBody)
		}
		if bad, _ := protocol.FindSecret(p.Body); bad {
			return nil, rpcErr(localrpc.ErrGeneric, "refusing to send: the text looks like it contains a secret")
		}
		ft := "topic_post"
		if method == "topic.ask" {
			ft = "topic_ask"
		}
		r, err := d.request(ctx, protocol.Frame{Type: ft, Topic: p.Topic, Body: p.Body}, nil)
		if err != nil {
			return nil, d.offlineErr(err)
		}
		if r.Type == "error" {
			return nil, relayErr(r)
		}
		return map[string]any{"message_id": r.MessageID}, nil
	case "agentd.status":
		return d.status(), nil
	}
	return nil, rpcErr(-32601, "unknown method %s", method)
}

func (d *Daemon) offlineErr(err error) *localrpc.RPCError {
	if errors.Is(err, errOffline) {
		return rpcErr(localrpc.ErrRelayOffline, "relay offline")
	}
	return rpcErr(localrpc.ErrGeneric, "%v", err)
}

func (d *Daemon) rpcSend(ctx context.Context, typ string, p sendParams, body string) (any, *localrpc.RPCError) {
	if err := protocol.ValidateSend(typ, p.To, body); err != nil && !(typ == protocol.TypeAnswer && len(p.To) == 0 && body != "") {
		return nil, rpcErr(-32602, "%v", err)
	}
	if bad, _ := protocol.FindSecret(body); bad {
		return nil, rpcErr(localrpc.ErrGeneric, "refusing to send: the message looks like it contains a secret (API key, token or .env content)")
	}
	if err := protocol.CheckRef(p.Ref); err != nil {
		return nil, rpcErr(localrpc.ErrGeneric, "refusing to send: %v", err)
	}
	if p.Task != "" && !protocol.ValidTaskID(p.Task) {
		return nil, rpcErr(-32602, "bad task id")
	}
	f := protocol.Frame{Type: "send", ClientMsgID: randID(), To: p.To, MsgType: typ, Body: body, Ref: p.Ref, Task: p.Task, ReplyTo: p.ReplyTo, Hops: p.Hops}
	var queuedN int
	_ = d.db.QueryRow(`SELECT COUNT(*) FROM outbox`).Scan(&queuedN)
	if queuedN >= 1000 {
		return nil, rpcErr(localrpc.ErrLimit, "local outbox is full (%d messages waiting for the relay)", queuedN)
	}
	// Persist first, so a crash or a dropped link cannot lose it.
	fb, _ := json.Marshal(f)
	if _, err := d.db.Exec(`INSERT INTO outbox(client_msg_id,frame_json,created_at) VALUES(?,?,?)`, f.ClientMsgID, string(fb), time.Now().UnixNano()); err != nil {
		return nil, rpcErr(localrpc.ErrGeneric, "local queue: %v", err)
	}
	r, err := d.request(ctx, f, nil)
	if err != nil {
		e := d.offlineErr(err)
		if e.Code == localrpc.ErrRelayOffline {
			e.Message = "relay offline; message queued and will be sent on reconnect"
			e.Data, _ = json.Marshal(map[string]string{"client_msg_id": f.ClientMsgID})
		}
		return nil, e
	}
	_, _ = d.db.Exec(`DELETE FROM outbox WHERE client_msg_id=?`, f.ClientMsgID)
	if r.Type == "error" {
		return nil, relayErr(r)
	}
	return map[string]any{"message_id": r.MessageID}, nil
}

// offlineAskSec caps how long a blocking ask waits for a role that is offline.
const offlineAskSec = 60

func (d *Daemon) rpcAsk(ctx context.Context, p sendParams) (any, *localrpc.RPCError) {
	q := p.Question
	if q == "" {
		q = p.Body
	}
	if err := protocol.ValidateSend(protocol.TypeAsk, p.To, q); err != nil {
		return nil, rpcErr(-32602, "%v", err)
	}
	if bad, _ := protocol.FindSecret(q); bad {
		return nil, rpcErr(localrpc.ErrGeneric, "refusing to send: the question looks like it contains a secret")
	}
	timeout := p.Timeout
	if timeout <= 0 {
		timeout = 600
	}
	if timeout > 3600 {
		timeout = 3600
	}
	// A role with no machine online may come back, so the ask is still sent, but the
	// caller is not held for the full timeout: it waits at most offlineAskSec.
	if role, _, err := protocol.ParseAddress(p.To[0]); err == nil && timeout > offlineAskSec {
		if pr, err := d.request(ctx, protocol.Frame{Type: "peers"}, nil); err == nil && pr.Type == "peers_result" {
			for _, pe := range pr.Peers {
				if pe.Role == role && !pe.Online {
					timeout = offlineAskSec
				}
			}
		}
	}
	f := protocol.Frame{Type: "send", ClientMsgID: randID(), To: p.To, MsgType: protocol.TypeAsk, Body: q, Task: p.Task, Hops: p.Hops, TimeoutSec: timeout}
	wait := make(chan askResult, 1)
	var msgID string
	// Register the waiter inside the read loop so an answer cannot overtake us.
	r, err := d.request(ctx, f, func(rf protocol.Frame) {
		if rf.Type == "send_ok" {
			msgID = rf.MessageID
			d.mu.Lock()
			d.waiters[rf.MessageID] = wait
			d.mu.Unlock()
		}
	})
	if err != nil {
		return nil, d.offlineErr(err) // asks are never queued: nobody could wait for them
	}
	if r.Type == "error" {
		return nil, relayErr(r)
	}
	defer func() { d.mu.Lock(); delete(d.waiters, msgID); d.mu.Unlock() }()
	select {
	case res := <-wait:
		return map[string]any{"message_id": msgID, "status": res.Status, "answer": res.Answer, "ref": res.Ref}, nil
	case <-ctx.Done():
		return nil, rpcErr(localrpc.ErrGeneric, "caller went away")
	case <-time.After(time.Duration(timeout+15) * time.Second):
		return nil, rpcErr(localrpc.ErrTimeout, "no answer within %ds", timeout)
	}
}

// rpcInbox returns queued messages of the calling session (all sessions when the
// caller names none, as relayctl does for its own user).
func (d *Daemon) rpcInbox(limit int, session string) (any, *localrpc.RPCError) {
	if limit <= 0 || limit > 50 {
		limit = 10
	}
	rows, err := d.db.Query(`SELECT message_id, session, envelope_json FROM inbox WHERE state='queued' AND (?='' OR session=?) ORDER BY message_id LIMIT ?`, session, session, limit)
	if err != nil {
		return nil, rpcErr(localrpc.ErrGeneric, "%v", err)
	}
	type row struct{ id, sess string }
	var out []protocol.Envelope
	var taken []row
	for rows.Next() {
		var r row
		var js string
		var e protocol.Envelope
		_ = rows.Scan(&r.id, &r.sess, &js)
		if json.Unmarshal([]byte(js), &e) == nil {
			out = append(out, e)
			taken = append(taken, r)
		}
	}
	rows.Close()
	for _, r := range taken { // reading consumes: they won't wake the mailbox again
		d.setState(r.sess, []string{r.id}, "handled", false)
	}
	if out == nil {
		out = []protocol.Envelope{}
	}
	return map[string]any{"messages": out}, nil
}

func (d *Daemon) status() map[string]any {
	d.mu.Lock()
	sess := map[string]string{}
	for n, s := range d.sess {
		sess[n] = s.status
	}
	online := d.online
	d.mu.Unlock()
	return map[string]any{"online": online, "role": d.Cfg.Machine.Role, "channel": d.Cfg.Machine.Channel,
		"sessions": sess, "queue": d.queueLen(), "wakes_last_hour": d.wakesLastHour(), "max_wakes_per_hour": d.Cfg.Runner.MaxWakesPerHour}
}

// pruneLoop keeps the local queues bounded: handled/failed inbox rows are kept
// for a week (long enough to dedupe the relay's redeliveries), then dropped.
func (d *Daemon) pruneLoop(ctx context.Context) {
	for {
		cut := time.Now().Add(-7 * 24 * time.Hour).Unix()
		_, _ = d.db.Exec(`DELETE FROM inbox WHERE state IN ('handled','failed') AND received_at<?`, cut)
		_, _ = d.db.Exec(`UPDATE inbox SET state='failed' WHERE state='queued' AND received_at<?`, cut) // too old to act on
		_, _ = d.db.Exec(`DELETE FROM outbox WHERE created_at<?`, time.Now().Add(-7*24*time.Hour).UnixNano())
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Hour):
		}
	}
}
