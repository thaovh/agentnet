package hub

import (
	"context"
	"encoding/json"
	"net/http"
	"sync"
	"time"

	"github.com/coder/websocket"

	"agentnet/internal/auth"
	"agentnet/internal/protocol"
	"agentnet/internal/store"
)

const (
	heartbeatSec = 20
	backlogBatch = 100 // well under the 512-frame send buffer
)

type Conn struct {
	h      *Hub
	m      *store.Machine
	ws     *websocket.Conn
	out    chan []byte
	cancel context.CancelFunc
	once   sync.Once
}

func (c *Conn) send(f protocol.Frame) {
	select {
	case c.out <- f.Marshal():
	default:
		c.closeWith(int(websocket.StatusPolicyViolation), "slow consumer")
	}
}

func (c *Conn) closeWith(code int, reason string) {
	c.once.Do(func() {
		go func() {
			_ = c.ws.Close(websocket.StatusCode(code), reason)
			c.cancel()
		}()
	})
}

// ServeWS handles GET /ws.
func (h *Hub) ServeWS(w http.ResponseWriter, r *http.Request) {
	ws, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{protocol.Subprotocol}})
	if err != nil {
		return
	}
	ws.SetReadLimit(64 * 1024)
	if ws.Subprotocol() != protocol.Subprotocol {
		_ = ws.Close(protocol.CloseBadVersion, "unsupported protocol")
		return
	}
	m, err := h.St.MachineByToken(auth.BearerToken(r.Header.Get("Authorization")))
	if err != nil {
		_ = ws.Close(protocol.CloseUnauthorized, "unauthorized")
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	c := &Conn{h: h, m: m, ws: ws, out: make(chan []byte, 512), cancel: cancel}
	defer cancel()

	c.send(protocol.Frame{Type: "hello", MachineID: m.ID, Role: m.Role, Channel: m.ChannelName, HeartbeatSec: heartbeatSec})

	// writer
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case b := <-c.out:
				wctx, wc := context.WithTimeout(ctx, 15*time.Second)
				err := ws.Write(wctx, websocket.MessageText, b)
				wc()
				if err != nil {
					c.closeWith(int(websocket.StatusGoingAway), "write failed")
					return
				}
			}
		}
	}()

	// first frame must be register
	rctx, rc := context.WithTimeout(ctx, 10*time.Second)
	_, data, err := ws.Read(rctx)
	rc()
	var reg protocol.Frame
	if err != nil || json.Unmarshal(data, &reg) != nil || reg.Type != "register" {
		c.closeWith(int(websocket.StatusProtocolError), "expected register")
		<-ctx.Done()
		return
	}
	_ = h.St.SetSessions(m.ID, sanitizeSessions(reg.Sessions))
	h.St.Touch(m.ID)

	// Atomically publish the backlog and then the connection, so live
	// deliveries cannot overtake older pending ones.
	h.mu.Lock()
	if old := h.conns[m.ID]; old != nil {
		old.closeWith(protocol.CloseReplaced, "replaced by newer connection")
	}
	// Only a bounded first batch goes out now; the janitor feeds the rest as
	// acks free room, so a large backlog can never overflow the send buffer
	// and get the connection closed as a "slow consumer".
	pending, _ := h.St.OpenDeliveries(m.ID, backlogBatch)
	c.send(protocol.Frame{Type: "ready", PendingCount: len(pending)})
	for _, e := range pending {
		h.St.MarkSent(e.ID, m.ID)
		env := wire(e, m.ChannelName)
		c.send(protocol.Frame{Type: "deliver", Envelope: &env})
	}
	h.conns[m.ID] = c
	h.mu.Unlock()
	// A revoke that ran while we were still handshaking found no connection to
	// close; look again now that we are published.
	if cur, err := h.St.MachineByID(m.ID); err != nil || cur.Revoked {
		h.mu.Lock()
		if h.conns[m.ID] == c {
			delete(h.conns, m.ID)
		}
		h.mu.Unlock()
		c.closeWith(protocol.CloseUnauthorized, "revoked")
		<-ctx.Done()
		return
	}
	audited := h.auditConn(m.ID)
	if audited {
		h.St.Audit(m.ChannelID, m.Role, "connect", map[string]any{"machine": m.ID})
	}
	// Tasks that became ready while this role had no connected/registered machine.
	h.taskMu.Lock()
	for _, id := range h.St.TaskReadyUndelivered(m.ChannelID, m.ID, m.Role) {
		if t, err := h.St.GetTask(m.ChannelID, id); err == nil {
			h.emitReady(m.ChannelID, *t, nil)
		}
	}
	h.taskMu.Unlock()
	h.poke(m.ChannelID)

	defer func() {
		h.mu.Lock()
		if h.conns[m.ID] == c {
			delete(h.conns, m.ID)
		}
		h.mu.Unlock()
		h.St.Touch(m.ID)
		if audited {
			h.St.Audit(m.ChannelID, m.Role, "disconnect", map[string]any{"machine": m.ID})
		}
		h.poke(m.ChannelID)
	}()

	// heartbeat: ping every 20s, give up after 60s of silence
	go func() {
		t := time.NewTicker(heartbeatSec * time.Second)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				pctx, pc := context.WithTimeout(ctx, 60*time.Second)
				err := ws.Ping(pctx)
				pc()
				if err != nil {
					c.closeWith(int(websocket.StatusGoingAway), "heartbeat timeout")
					return
				}
				h.St.Touch(m.ID)
			}
		}
	}()

	for {
		_, data, err := ws.Read(ctx)
		if err != nil {
			c.closeWith(int(websocket.StatusNormalClosure), "bye")
			return
		}
		var f protocol.Frame
		if json.Unmarshal(data, &f) != nil {
			c.send(protocol.Frame{Type: "error", Code: protocol.ErrInvalid, Message: "malformed frame"})
			continue
		}
		c.handle(f)
	}
}

func sanitizeSessions(in []protocol.Session) []protocol.Session {
	out := make([]protocol.Session, 0, len(in))
	for _, s := range in {
		if _, _, err := protocol.ParseAddress("x/" + s.Name); err != nil {
			continue
		}
		if len(out) >= 32 {
			break
		}
		out = append(out, s)
	}
	return out
}

func (c *Conn) fail(req string, e *Err) {
	c.send(protocol.Frame{Type: "error", ReqID: req, Code: e.Code, Message: e.Msg})
}

func (c *Conn) handle(f protocol.Frame) {
	h, m := c.h, c.m
	switch f.Type {
	case "send":
		id, e := h.Send(m, f)
		if e != nil {
			c.fail(f.ReqID, e)
			return
		}
		c.send(protocol.Frame{Type: "send_ok", ReqID: f.ReqID, MessageID: id})
	case "ack":
		h.St.Ack(f.MessageID, m.ID)
	case "session_update":
		if !h.rateOK(m.ID + ":ctl") {
			c.fail(f.ReqID, perr(protocol.ErrRateLimited, "too many state updates"))
			return
		}
		_ = h.St.SetSessions(m.ID, sanitizeSessions(f.Sessions))
		h.poke(m.ChannelID)
	case "peers":
		if !h.rateOK(m.ID + ":ctl") {
			c.fail(f.ReqID, perr(protocol.ErrRateLimited, "too many requests"))
			return
		}
		c.send(protocol.Frame{Type: "peers_result", ReqID: f.ReqID, Peers: h.Peers(m.ChannelID)})
	case "task_list":
		if !h.rateOK(m.ID + ":ctl") {
			c.fail(f.ReqID, perr(protocol.ErrRateLimited, "too many requests"))
			return
		}
		ts, err := h.St.ListTasks(m.ChannelID)
		if err != nil {
			c.fail(f.ReqID, perr(protocol.ErrInvalid, "store error"))
			return
		}
		c.send(protocol.Frame{Type: "task_list_result", ReqID: f.ReqID, Tasks: ts})
	case "task_update":
		if !h.rateOK(m.ID + ":ctl") {
			c.fail(f.ReqID, perr(protocol.ErrRateLimited, "too many state updates"))
			return
		}
		t, e := h.MachineTaskUpdate(m, f.TaskID, f.Status, f.Note, f.Ref)
		if e != nil {
			c.fail(f.ReqID, e)
			return
		}
		c.send(protocol.Frame{Type: "task_changed", ReqID: f.ReqID, Changed: t})
	case "topic_read":
		tp, e := h.MachineTopicRead(m, f.Topic)
		if e != nil {
			c.fail(f.ReqID, e)
			return
		}
		c.send(protocol.Frame{Type: "topic_result", ReqID: f.ReqID, TopicInfo: tp})
	case "topic_post", "topic_ask":
		var id string
		var e *Err
		if f.Type == "topic_post" {
			id, e = h.MachineTopicPost(m, f.Topic, f.Body)
		} else {
			id, e = h.MachineTopicAsk(m, f.Topic, f.Body)
		}
		if e != nil {
			c.fail(f.ReqID, e)
			return
		}
		c.send(protocol.Frame{Type: "send_ok", ReqID: f.ReqID, MessageID: id})
	default:
		c.fail(f.ReqID, perr(protocol.ErrInvalid, "unknown frame type %q", f.Type))
	}
}
