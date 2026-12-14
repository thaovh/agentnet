// Package hub routes messages between connected machines and owns the rules
// that need the whole picture: hop limits, rate limits, task unlocking.
package hub

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"time"

	"agentnet/internal/config"
	"agentnet/internal/protocol"
	"agentnet/internal/store"
	"agentnet/internal/tasks"
)

// Err is a protocol-level rejection carried back in an "error" frame.
type Err struct{ Code, Msg string }

func (e *Err) Error() string { return e.Code + ": " + e.Msg }

func perr(code, f string, a ...any) *Err { return &Err{code, fmt.Sprintf(f, a...)} }

type Hub struct {
	St  *store.Store
	Lim config.Relay

	mu       sync.Mutex // guards conns, rates, subs
	conns    map[string]*Conn
	rates    map[string][]time.Time
	subs     map[chan struct{}]string // dashboard subscriber -> channel id
	lastConn map[string]time.Time     // machine id -> last audited connect

	taskMu sync.Mutex // serialises task state transitions
}

func New(st *store.Store, cfg config.Relay) *Hub {
	return &Hub{St: st, Lim: cfg, conns: map[string]*Conn{}, rates: map[string][]time.Time{}, subs: map[chan struct{}]string{}}
}

// Subscribe returns a channel poked whenever dashboard-visible state changes.
// A subscriber only hears about its own channel, so one channel's admin cannot
// watch another channel's activity.
func (h *Hub) Subscribe(channelID string) (<-chan struct{}, func()) {
	ch := make(chan struct{}, 1)
	h.mu.Lock()
	h.subs[ch] = channelID
	h.mu.Unlock()
	return ch, func() { h.mu.Lock(); delete(h.subs, ch); h.mu.Unlock() }
}

func (h *Hub) poke(channelID string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for ch, id := range h.subs {
		if id != channelID {
			continue
		}
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

func (h *Hub) Online(machineID string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	_, ok := h.conns[machineID]
	return ok
}

// Disconnect closes a machine's live connection (used on revoke).
func (h *Hub) Disconnect(machineID string, code int, reason string) {
	h.mu.Lock()
	c := h.conns[machineID]
	h.mu.Unlock()
	if c != nil {
		c.closeWith(code, reason)
	}
}

func (h *Hub) rateOK(machineID string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	now := time.Now()
	cut := now.Add(-time.Minute)
	w := h.rates[machineID][:0]
	for _, t := range h.rates[machineID] {
		if t.After(cut) {
			w = append(w, t)
		}
	}
	if len(w) >= h.Lim.Limits.MessagesPerMinute {
		h.rates[machineID] = w
		return false
	}
	h.rates[machineID] = append(w, now)
	return true
}

// wire converts a stored envelope (channel id) into what machines see.
func wire(e protocol.Envelope, channelName string) protocol.Envelope {
	e.Channel = channelName
	return e
}

// deliver pushes env to a machine if online; otherwise it stays pending.
func (h *Hub) deliver(machineID string, env protocol.Envelope) {
	h.mu.Lock()
	c := h.conns[machineID]
	h.mu.Unlock()
	if c == nil {
		return
	}
	h.St.MarkSent(env.ID, machineID)
	e := wire(env, c.m.ChannelName)
	c.send(protocol.Frame{Type: "deliver", Envelope: &e})
}

func (h *Hub) resolve(channelID string, sender *store.Machine, to []string) ([]string, *Err) {
	machines, err := h.St.ListMachines(channelID)
	if err != nil {
		return nil, perr(protocol.ErrInvalid, "store error")
	}
	byRole := map[string][]string{}
	for _, m := range machines {
		byRole[m.Role] = append(byRole[m.Role], m.ID)
	}
	seen := map[string]bool{}
	var out []string
	add := func(id string) {
		if !seen[id] {
			seen[id] = true
			out = append(out, id)
		}
	}
	for _, a := range to {
		role, _, err := protocol.ParseAddress(a)
		if err != nil {
			return nil, perr(protocol.ErrInvalid, "%v", err)
		}
		if role == "*" {
			for _, m := range machines {
				if sender == nil || m.ID != sender.ID {
					add(m.ID)
				}
			}
			continue
		}
		ids := byRole[role]
		if len(ids) == 0 {
			return nil, perr(protocol.ErrUnknownRole, "no machine has role %q in this channel", role)
		}
		for _, id := range ids {
			add(id)
		}
	}
	return out, nil
}

// Send validates and routes a message from a machine. It is shared by the
// WebSocket "send" frame and POST /api/messages.
func (h *Hub) Send(m *store.Machine, f protocol.Frame) (string, *Err) {
	if f.ClientMsgID != "" {
		if id, ok := h.St.ClientMsg(m.ID, f.ClientMsgID); ok {
			return id, nil
		}
	}
	if !h.rateOK(m.ID) {
		return "", perr(protocol.ErrRateLimited, "more than %d messages per minute", h.Lim.Limits.MessagesPerMinute)
	}
	to := f.To
	var parent *protocol.Envelope
	if f.MsgType == protocol.TypeAnswer {
		if f.ReplyTo == "" {
			return "", perr(protocol.ErrInvalid, "answer needs reply_to")
		}
		p, err := h.St.Message(f.ReplyTo)
		if err != nil || p.Channel != m.ChannelID {
			return "", perr(protocol.ErrNotFound, "reply_to message not found")
		}
		if p.Type != protocol.TypeAsk || !addressed(p.To, m.Role) {
			return "", perr(protocol.ErrInvalid, "reply_to is not a question addressed to %s", m.Role)
		}
		parent = p
		to = []string{p.From}
	}
	if err := protocol.ValidateSend(f.MsgType, to, f.Body); err != nil {
		return "", perr(protocol.ErrInvalid, "%v", err)
	}
	if f.Task != "" && !protocol.ValidTaskID(f.Task) {
		return "", perr(protocol.ErrInvalid, "bad task id")
	}
	if bad, _ := protocol.FindSecret(f.Body); bad {
		return "", perr(protocol.ErrSecret, "message looks like it contains a secret; not sent")
	}
	if err := protocol.CheckRef(f.Ref); err != nil {
		return "", perr(protocol.ErrSecret, "%v", err)
	}
	recips, e := h.resolve(m.ChannelID, m, to)
	if e != nil {
		return "", e
	}
	hops := f.Hops
	if hops < 0 {
		hops = 0
	}
	if len(f.ClientMsgID) > 64 {
		return "", perr(protocol.ErrInvalid, "client_msg_id longer than 64 bytes")
	}
	if parent != nil && parent.Hops+1 > hops {
		hops = parent.Hops + 1
	}
	if hops > h.Lim.Limits.MaxHops {
		return "", perr(protocol.ErrHopsExceeded, "hop limit %d reached", h.Lim.Limits.MaxHops)
	}
	now := time.Now()
	var exp int64
	if f.MsgType == protocol.TypeAsk {
		if f.Task != "" && h.St.AskCount(m.ChannelID, f.Task, m.Role) >= h.Lim.Limits.MaxAsksPerTask {
			return "", perr(protocol.ErrAskLimit, "task %s used all %d questions", f.Task, h.Lim.Limits.MaxAsksPerTask)
		}
		t := f.TimeoutSec
		if t <= 0 {
			t = h.Lim.Limits.AskTimeoutSec
		}
		if t > 3600 {
			t = 3600
		}
		exp = now.Add(time.Duration(t) * time.Second).Unix()
	} else {
		exp = now.Add(time.Duration(h.Lim.Limits.NotifyTTLDays) * 24 * time.Hour).Unix()
	}
	var reply *string
	if f.ReplyTo != "" {
		r := f.ReplyTo
		reply = &r
	}
	ref := f.Ref
	if ref.Empty() {
		ref = nil
	}
	env, err := h.St.AddMessage(store.NewMsg{
		Env: protocol.Envelope{Channel: m.ChannelID, From: m.Role, To: to, Type: f.MsgType, ReplyTo: reply,
			Task: f.Task, Hops: hops, Body: f.Body, Ref: ref},
		Recipients: recips, ExpiresAt: exp, SenderMachine: m.ID, ClientMsgID: f.ClientMsgID,
	})
	if err != nil {
		return "", perr(protocol.ErrInvalid, "store: %v", err)
	}
	h.St.Audit(m.ChannelID, m.Role, "message", map[string]any{"id": env.ID, "type": env.Type, "to": env.To, "task": env.Task, "hops": env.Hops})
	for _, id := range recips {
		h.deliver(id, env)
	}
	h.poke(m.ChannelID)
	return env.ID, nil
}

func addressed(to []string, role string) bool {
	for _, a := range to {
		r, _, err := protocol.ParseAddress(a)
		if err == nil && (r == role || r == "*") {
			return true
		}
	}
	return false
}

// emitReady sends a task_ready message from the relay to the owning role.
func (h *Hub) emitReady(channelID string, t protocol.Task, all []protocol.Task) {
	machines, _ := h.St.MachinesByRole(channelID, t.OwnerRole)
	var ids []string
	for _, m := range machines {
		ids = append(ids, m.ID)
	}
	body := fmt.Sprintf("Việc %s %q đã sẵn sàng.", t.ID, t.Title)
	if t.Topic != "" {
		body += " Thuộc topic " + t.Topic + ": đọc phần <admin-message> đi kèm hoặc gọi topic_read."
	}
	if len(t.DependsOn) > 0 {
		body += " Phụ thuộc đã xong: " + joinStrings(t.DependsOn) + "."
	}
	exp := time.Now().Add(time.Duration(h.Lim.Limits.NotifyTTLDays) * 24 * time.Hour).Unix()
	env, err := h.St.AddMessage(store.NewMsg{
		Env: protocol.Envelope{Channel: channelID, From: protocol.RelayRole, To: []string{t.OwnerRole}, Type: protocol.TypeTaskReady,
			Task: t.ID, Body: body, Ref: t.Ref},
		Recipients: ids, ExpiresAt: exp,
	})
	if err != nil {
		return
	}
	h.St.Audit(channelID, "relay", "task_ready", map[string]any{"task": t.ID, "owner": t.OwnerRole})
	for _, id := range ids {
		h.deliver(id, env)
	}
	if t.Topic != "" {
		h.emitBrief(channelID, t, ids)
	}
}

func joinStrings(s []string) string {
	out := ""
	for i, x := range s {
		if i > 0 {
			out += ", "
		}
		out += x
	}
	return out
}

// settle promotes every blocked task whose dependencies are all done.
func (h *Hub) settle(channelID string) {
	for {
		all, err := h.St.ListTasks(channelID)
		if err != nil {
			return
		}
		un := tasks.Unlocked(all)
		if len(un) == 0 {
			return
		}
		for _, t := range un { // already ordered by priority desc
			if err := h.St.SetTaskStatus(channelID, t.ID, protocol.StatusReady, "", nil); err != nil {
				return
			}
			t.Status = protocol.StatusReady
			h.St.Audit(channelID, "relay", "task_status", map[string]any{"task": t.ID, "status": t.Status})
			h.emitReady(channelID, t, all)
			h.notifyTask(channelID, t.ID)
		}
	}
}

func (h *Hub) notifyTask(channelID, id string) {
	t, err := h.St.GetTask(channelID, id)
	if err != nil {
		return
	}
	machines, _ := h.St.MachinesByRole(channelID, t.OwnerRole)
	for _, m := range machines {
		h.mu.Lock()
		c := h.conns[m.ID]
		h.mu.Unlock()
		if c != nil {
			c.send(protocol.Frame{Type: "task_changed", Changed: t})
		}
	}
	h.poke(channelID)
}

// MachineTaskUpdate lets the owning machine move its own task forward.
func (h *Hub) MachineTaskUpdate(m *store.Machine, id, status, note string, ref *protocol.Ref) (*protocol.Task, *Err) {
	h.taskMu.Lock()
	defer h.taskMu.Unlock()
	t, err := h.St.GetTask(m.ChannelID, id)
	if err != nil {
		return nil, perr(protocol.ErrNotFound, "no such task %s", id)
	}
	if t.OwnerRole != m.Role {
		return nil, perr(protocol.ErrTaskNotOwned, "task %s belongs to %s", id, t.OwnerRole)
	}
	switch status {
	case protocol.StatusInProgress, protocol.StatusDone, protocol.StatusFailed:
	default:
		return nil, perr(protocol.ErrBadTransition, "machines may only set in_progress, done or failed")
	}
	if t.Status == status {
		return t, nil // idempotent
	}
	if err := tasks.CheckMachineTransition(t.Status, status); err != nil {
		return nil, perr(protocol.ErrBadTransition, "%v", err)
	}
	if len(note) > protocol.MaxBody {
		note = protocol.TruncateUTF8(note, protocol.MaxBody)
	}
	if bad, _ := protocol.FindSecret(note); bad {
		return nil, perr(protocol.ErrSecret, "note looks like it contains a secret")
	}
	if err := protocol.CheckRef(ref); err != nil {
		return nil, perr(protocol.ErrSecret, "%v", err)
	}
	if err := h.St.SetTaskStatus(m.ChannelID, id, status, note, ref); err != nil {
		return nil, perr(protocol.ErrInvalid, "%v", err)
	}
	h.St.Audit(m.ChannelID, m.Role, "task_status", map[string]any{"task": id, "from": t.Status, "to": status, "note": note})
	// Keep a history entry in the message log (no recipients).
	_, _ = h.St.AddMessage(store.NewMsg{Env: protocol.Envelope{Channel: m.ChannelID, From: m.Role, To: []string{}, Type: protocol.TypeTaskUpdate,
		Task: id, Body: fmt.Sprintf("%s: %s -> %s %s", id, t.Status, status, note), Ref: ref}})
	if status == protocol.StatusDone {
		h.settle(m.ChannelID)
		h.checkTopic(m.ChannelID, t.Topic)
	}
	h.notifyTask(m.ChannelID, id)
	out, _ := h.St.GetTask(m.ChannelID, id)
	return out, nil
}

// ---- admin operations ----

func (h *Hub) AdminCreateTask(channelID string, t protocol.Task) (*protocol.Task, error) {
	h.taskMu.Lock()
	defer h.taskMu.Unlock()
	nt, err := h.St.CreateTask(channelID, t)
	if err != nil {
		return nil, err
	}
	h.St.Audit(channelID, "admin", "task_create", nt)
	if nt.Status == protocol.StatusReady {
		all, _ := h.St.ListTasks(channelID)
		h.emitReady(channelID, *nt, all)
	}
	h.poke(channelID)
	return nt, nil
}

func (h *Hub) AdminPatchTask(channelID, id string, p store.TaskPatch) (*protocol.Task, error) {
	h.taskMu.Lock()
	defer h.taskMu.Unlock()
	before, err := h.St.GetTask(channelID, id)
	if err != nil {
		return nil, err
	}
	nt, err := h.St.PatchTask(channelID, id, p)
	if err != nil {
		return nil, err
	}
	h.St.Audit(channelID, "admin", "task_patch", map[string]any{"task": id, "patch": p})
	if nt.Status == protocol.StatusReady && (before.Status != protocol.StatusReady || (p.OwnerRole != nil && *p.OwnerRole != before.OwnerRole)) {
		all, _ := h.St.ListTasks(channelID)
		h.emitReady(channelID, *nt, all)
	}
	h.settle(channelID) // dependency edits or a forced done may unlock others
	h.checkTopic(channelID, nt.Topic)
	h.notifyTask(channelID, id)
	return nt, nil
}

func (h *Hub) AdminDeleteTask(channelID, id string) error {
	h.taskMu.Lock()
	defer h.taskMu.Unlock()
	if err := h.St.DeleteTask(channelID, id); err != nil {
		return err
	}
	h.St.Audit(channelID, "admin", "task_delete", map[string]any{"task": id})
	h.poke(channelID)
	return nil
}

func (h *Hub) Peers(channelID string) []protocol.Peer {
	machines, _ := h.St.ListMachines(channelID)
	out := make([]protocol.Peer, 0, len(machines))
	for _, m := range machines {
		p := protocol.Peer{Role: m.Role, Online: h.Online(m.ID), Sessions: []string{}}
		for _, s := range m.Sessions {
			p.Sessions = append(p.Sessions, s.Name)
		}
		out = append(out, p)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Role < out[j].Role })
	return out
}

// Run starts the background janitor: redelivery, expiry, stale-ready flags.
func (h *Hub) Run(ctx context.Context) {
	t := time.NewTicker(2 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			h.janitor()
		}
	}
}

func (h *Hub) janitor() {
	now := time.Now()
	h.mu.Lock()
	ids := make([]string, 0, len(h.conns))
	for id := range h.conns {
		ids = append(ids, id)
	}
	h.mu.Unlock()
	// only machines that are connected: rows of offline machines would otherwise
	// fill the LIMIT and starve everyone else's redelivery
	stale, _ := h.St.StaleSent(now.Add(-time.Duration(h.Lim.Limits.RedeliverAfterSec)*time.Second).Unix(), ids)
	for _, s := range stale {
		h.deliver(s.MachineID, s.Env)
	}
	// feed backlog that did not fit in the connect-time batch
	for _, id := range ids {
		if h.queueDepth(id) > backlogBatch/2 { // the writer is still busy; wait for acks
			continue
		}
		more, _ := h.St.PendingFor(id, backlogBatch)
		for _, e := range more {
			h.deliver(id, e)
		}
	}
	asks, _ := h.St.ExpireDue(now.Unix())
	for _, a := range asks {
		machines, _ := h.St.MachinesByRole(a.Env.Channel, a.Env.From)
		for _, m := range machines {
			h.mu.Lock()
			c := h.conns[m.ID]
			h.mu.Unlock()
			if c != nil {
				c.send(protocol.Frame{Type: "ask_expired", MessageID: a.Env.ID})
			}
		}
		h.St.Audit(a.Env.Channel, "relay", "ask_expired", map[string]any{"id": a.Env.ID, "from": a.Env.From, "to": a.Env.To})
	}
	for _, a := range asks {
		h.poke(a.Env.Channel)
	}
}

// Poke is the exported form used by HTTP handlers after admin changes.
func (h *Hub) Poke(channelID string) { h.poke(channelID) }

// queueDepth is how many frames wait to be written to a machine.
func (h *Hub) queueDepth(machineID string) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	if c := h.conns[machineID]; c != nil {
		return len(c.out)
	}
	return 0
}

// auditConn reports whether a connect of this machine should be written to the
// audit log. A machine that reconnects in a tight loop is audited at most once
// a minute, so it cannot push other events out of the log.
func (h *Hub) auditConn(machineID string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.lastConn == nil {
		h.lastConn = map[string]time.Time{}
	}
	now := time.Now()
	if t, ok := h.lastConn[machineID]; ok && now.Sub(t) < time.Minute {
		return false
	}
	if len(h.lastConn) > 10000 {
		for k, t := range h.lastConn {
			if now.Sub(t) >= time.Minute {
				delete(h.lastConn, k)
			}
		}
	}
	h.lastConn[machineID] = now
	return true
}
