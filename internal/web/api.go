// Package web serves the relay's HTTP API and dashboard.
package web

import (
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"agentnet/internal/auth"
	"agentnet/internal/config"
	"agentnet/internal/hub"
	"agentnet/internal/protocol"
	"agentnet/internal/store"
)

type Server struct {
	H   *hub.Hub
	St  *store.Store
	Cfg config.Relay
	TLS bool

	sess    *sessions
	loginRL *limiter
	joinRL  *limiter
	proxies []*net.IPNet
}

func NewServer(h *hub.Hub, st *store.Store, cfg config.Relay, tls bool) *Server {
	return &Server{H: h, St: st, Cfg: cfg, TLS: tls, sess: newSessions(),
		loginRL: newLimiter(10, time.Minute), joinRL: newLimiter(10, time.Minute),
		proxies: parseProxies(cfg.Server.TrustedProxies)}
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.healthz)
	mux.HandleFunc("GET /ws", s.H.ServeWS)
	mux.HandleFunc("POST /api/join", s.join)
	mux.HandleFunc("POST /api/invites", s.admin(s.invite))
	mux.HandleFunc("GET /api/machines", s.admin(s.machines))
	mux.HandleFunc("DELETE /api/machines/{id}", s.admin(s.revoke))
	mux.HandleFunc("GET /api/tasks", s.admin(s.listTasks))
	mux.HandleFunc("POST /api/tasks", s.admin(s.createTask))
	mux.HandleFunc("PATCH /api/tasks/{id}", s.admin(s.patchTask))
	mux.HandleFunc("DELETE /api/tasks/{id}", s.admin(s.deleteTask))
	mux.HandleFunc("GET /api/messages", s.admin(s.history))
	mux.HandleFunc("GET /api/audit", s.admin(s.audit))
	mux.HandleFunc("POST /api/messages", s.postMessage)
	mux.HandleFunc("POST /api/topics", s.admin(s.createTopic))
	mux.HandleFunc("GET /api/topics", s.admin(s.listTopics))
	mux.HandleFunc("GET /api/topics/{id}", s.admin(s.getTopic))
	mux.HandleFunc("POST /api/topics/{id}/replies", s.admin(s.replyTopic))
	mux.HandleFunc("PATCH /api/topics/{id}", s.admin(s.patchTopic))
	s.dashboardRoutes(mux)
	return s.secure(mux)
}

func (s *Server) secure(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("X-Frame-Options", "DENY")
		h.Set("Referrer-Policy", "no-referrer")
		h.Set("Content-Security-Policy", "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; form-action 'self'; frame-ancestors 'none'; base-uri 'none'")
		if s.TLS {
			h.Set("Strict-Transport-Security", "max-age=31536000")
		}
		next.ServeHTTP(w, r)
	})
}

// ---- helpers ----

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func httpErr(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}

func decode(w http.ResponseWriter, r *http.Request, v any) bool {
	r.Body = http.MaxBytesReader(w, r.Body, 256<<10)
	dec := json.NewDecoder(r.Body)
	if err := dec.Decode(v); err != nil {
		httpErr(w, 400, "invalid JSON body")
		return false
	}
	return true
}

func storeStatus(err error) int {
	switch {
	case errors.Is(err, store.ErrNotFound):
		return 404
	case errors.Is(err, store.ErrConflict):
		return 409
	case errors.Is(err, store.ErrInvalid):
		return 400
	}
	return 500
}

func peerIP(r *http.Request) string {
	h, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return h
}

func parseProxies(list []string) []*net.IPNet {
	var out []*net.IPNet
	for _, e := range list {
		if !strings.Contains(e, "/") {
			if ip := net.ParseIP(e); ip != nil {
				if ip.To4() != nil {
					e += "/32"
				} else {
					e += "/128"
				}
			}
		}
		if _, n, err := net.ParseCIDR(e); err == nil {
			out = append(out, n)
		}
	}
	return out
}

func (s *Server) trusted(ip string) bool {
	a := net.ParseIP(ip)
	for _, n := range s.proxies {
		if a != nil && n.Contains(a) {
			return true
		}
	}
	return false
}

// clientIP is the address a request counts against. Behind a configured reverse
// proxy it walks X-Forwarded-For from the right and takes the first address that
// is not itself a trusted proxy; without trusted_proxies the header is ignored,
// so a client cannot choose its own bucket.
func (s *Server) clientIP(r *http.Request) string {
	ip := peerIP(r)
	if len(s.proxies) == 0 || !s.trusted(ip) {
		return ip
	}
	parts := strings.Split(strings.Join(r.Header.Values("X-Forwarded-For"), ","), ",")
	for i := len(parts) - 1; i >= 0; i-- {
		c := strings.TrimSpace(parts[i])
		if c == "" {
			continue
		}
		if !s.trusted(c) {
			return c
		}
	}
	return ip
}

type limiter struct {
	mu   sync.Mutex
	n    int
	win  time.Duration
	hits map[string][]time.Time
}

func newLimiter(n int, win time.Duration) *limiter {
	return &limiter{n: n, win: win, hits: map[string][]time.Time{}}
}

// refund undoes the most recent hit of key (a success that should not count).
func (l *limiter) refund(key string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if v := l.hits[key]; len(v) > 0 {
		if v = v[:len(v)-1]; len(v) == 0 {
			delete(l.hits, key)
		} else {
			l.hits[key] = v
		}
	}
}

func (l *limiter) allow(key string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := time.Now()
	w := l.hits[key][:0]
	for _, t := range l.hits[key] {
		if now.Sub(t) < l.win {
			w = append(w, t)
		}
	}
	if len(w) >= l.n {
		l.hits[key] = w
		return false
	}
	l.hits[key] = append(w, now)
	if len(l.hits) > 10000 { // bound memory
		for k, v := range l.hits {
			if len(v) == 0 || now.Sub(v[len(v)-1]) > l.win {
				delete(l.hits, k)
			}
		}
	}
	return true
}

// authFailed answers a failed token check with 401.
func (s *Server) authFailed(w http.ResponseWriter, r *http.Request, msg string) {
	httpErr(w, 401, msg)
}

// authGate is checked BEFORE the token lookup. It reserves one attempt for the
// client address in a single locked step (so concurrent guesses cannot all slip
// under the limit); a request that turns out to carry a valid token gives the
// attempt back with authOK. Past the limit the answer is 429 even for a correct
// token, which bounds the guess rate.
func (s *Server) authGate(w http.ResponseWriter, r *http.Request) bool {
	if !s.loginRL.allow("api:" + s.clientIP(r)) {
		httpErr(w, 429, "too many failed attempts; try again later")
		return false
	}
	return true
}

func (s *Server) authOK(r *http.Request) { s.loginRL.refund("api:" + s.clientIP(r)) }

type adminHandler func(w http.ResponseWriter, r *http.Request, ch *store.Channel)

func (s *Server) admin(next adminHandler) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !s.authGate(w, r) {
			return
		}
		tok := auth.BearerToken(r.Header.Get("Authorization"))
		ch, err := s.St.ChannelByAdminToken(tok)
		if tok == "" || err != nil {
			s.authFailed(w, r, "admin token required")
			return
		}
		s.authOK(r)
		next(w, r, ch)
	}
}

// ---- handlers ----

func (s *Server) healthz(w http.ResponseWriter, r *http.Request) {
	if err := s.St.DB().PingContext(r.Context()); err != nil {
		httpErr(w, 503, "db unavailable")
		return
	}
	w.WriteHeader(200)
	_, _ = w.Write([]byte("ok"))
}

func (s *Server) join(w http.ResponseWriter, r *http.Request) {
	if !s.joinRL.allow(s.clientIP(r)) {
		httpErr(w, 429, "too many attempts")
		return
	}
	var req struct {
		Invite string `json:"invite"`
	}
	if !decode(w, r, &req) {
		return
	}
	m, tok, err := s.St.RedeemInvite(req.Invite)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			httpErr(w, 400, "invalid, used or expired invite")
			return
		}
		httpErr(w, storeStatus(err), "cannot join")
		return
	}
	s.St.Audit(m.ChannelID, m.Role, "join", map[string]any{"machine": m.ID})
	s.H.Poke(m.ChannelID)
	writeJSON(w, 200, map[string]any{"machine_id": m.ID, "role": m.Role, "channel": m.ChannelName, "token": tok})
}

func (s *Server) invite(w http.ResponseWriter, r *http.Request, ch *store.Channel) {
	var req struct {
		Role string `json:"role"`
	}
	if !decode(w, r, &req) {
		return
	}
	code, exp, err := s.St.CreateInvite(ch.ID, req.Role, 24*time.Hour)
	if err != nil {
		httpErr(w, storeStatus(err), err.Error())
		return
	}
	s.St.Audit(ch.ID, "admin", "invite", map[string]any{"role": req.Role})
	writeJSON(w, 200, map[string]any{"code": code, "expires_at": exp, "role": req.Role})
}

type machineView struct {
	ID       string             `json:"id"`
	Role     string             `json:"role"`
	Online   bool               `json:"online"`
	LastSeen int64              `json:"last_seen_at"`
	Sessions []protocol.Session `json:"sessions"`
}

func (s *Server) machineViews(channelID string) []machineView {
	ms, _ := s.St.ListMachines(channelID)
	out := make([]machineView, 0, len(ms))
	for _, m := range ms {
		out = append(out, machineView{ID: m.ID, Role: m.Role, Online: s.H.Online(m.ID), LastSeen: m.LastSeen, Sessions: m.Sessions})
	}
	return out
}

func (s *Server) machines(w http.ResponseWriter, r *http.Request, ch *store.Channel) {
	writeJSON(w, 200, s.machineViews(ch.ID))
}

func (s *Server) revoke(w http.ResponseWriter, r *http.Request, ch *store.Channel) {
	id := r.PathValue("id")
	if err := s.St.Revoke(ch.ID, id); err != nil {
		httpErr(w, storeStatus(err), "machine not found")
		return
	}
	s.H.Disconnect(id, protocol.CloseUnauthorized, "revoked")
	s.St.Audit(ch.ID, "admin", "revoke", map[string]any{"machine": id})
	s.H.Poke(ch.ID)
	w.WriteHeader(204)
}

func (s *Server) listTasks(w http.ResponseWriter, r *http.Request, ch *store.Channel) {
	ts, err := s.St.ListTasks(ch.ID)
	if err != nil {
		httpErr(w, 500, "store error")
		return
	}
	if ts == nil {
		ts = []protocol.Task{}
	}
	writeJSON(w, 200, ts)
}

func (s *Server) createTask(w http.ResponseWriter, r *http.Request, ch *store.Channel) {
	var t protocol.Task
	if !decode(w, r, &t) {
		return
	}
	t.Status = ""
	t.Topic = "" // topic tasks are made by creating a topic
	nt, err := s.H.AdminCreateTask(ch.ID, t)
	if err != nil {
		httpErr(w, storeStatus(err), err.Error())
		return
	}
	writeJSON(w, 201, nt)
}

func (s *Server) patchTask(w http.ResponseWriter, r *http.Request, ch *store.Channel) {
	var p store.TaskPatch
	if !decode(w, r, &p) {
		return
	}
	nt, err := s.H.AdminPatchTask(ch.ID, r.PathValue("id"), p)
	if err != nil {
		httpErr(w, storeStatus(err), err.Error())
		return
	}
	writeJSON(w, 200, nt)
}

func (s *Server) deleteTask(w http.ResponseWriter, r *http.Request, ch *store.Channel) {
	if err := s.H.AdminDeleteTask(ch.ID, r.PathValue("id")); err != nil {
		httpErr(w, storeStatus(err), err.Error())
		return
	}
	w.WriteHeader(204)
}

func (s *Server) wireEnvs(ch *store.Channel, in []protocol.Envelope) []protocol.Envelope {
	for i := range in {
		in[i].Channel = ch.Name
	}
	if in == nil {
		in = []protocol.Envelope{}
	}
	return in
}

func (s *Server) history(w http.ResponseWriter, r *http.Request, ch *store.Channel) {
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	msgs, err := s.St.ListMessages(ch.ID, r.URL.Query().Get("after"), limit)
	if err != nil {
		httpErr(w, 500, "store error")
		return
	}
	writeJSON(w, 200, s.wireEnvs(ch, msgs))
}

func (s *Server) audit(w http.ResponseWriter, r *http.Request, ch *store.Channel) {
	rows, err := s.St.ListAudit(ch.ID, 200)
	if err != nil {
		httpErr(w, 500, "store error")
		return
	}
	if rows == nil {
		rows = []store.AuditRow{}
	}
	writeJSON(w, 200, rows)
}

// postMessage lets CI (no agentd) send a message as a machine, and optionally
// mark one of that machine's tasks with a status in the same call.
func (s *Server) postMessage(w http.ResponseWriter, r *http.Request) {
	if !s.authGate(w, r) {
		return
	}
	tok := auth.BearerToken(r.Header.Get("Authorization"))
	m, err := s.St.MachineByToken(tok)
	if tok == "" || err != nil {
		s.authFailed(w, r, "machine token required")
		return
	}
	s.authOK(r)
	var req struct {
		To         []string      `json:"to"`
		MsgType    string        `json:"msg_type"`
		Body       string        `json:"body"`
		Ref        *protocol.Ref `json:"ref"`
		Task       string        `json:"task"`
		TaskStatus string        `json:"task_status"`
		ClientID   string        `json:"client_msg_id"`
	}
	if !decode(w, r, &req) {
		return
	}
	if req.MsgType == "" {
		req.MsgType = protocol.TypeNotify
	}
	if req.MsgType == protocol.TypeAsk || req.MsgType == protocol.TypeAnswer {
		httpErr(w, 400, "only notify messages can be posted over HTTP")
		return
	}
	id, e := s.H.Send(m, protocol.Frame{MsgType: req.MsgType, To: req.To, Body: req.Body, Ref: req.Ref, Task: req.Task, ClientMsgID: req.ClientID})
	if e != nil {
		code := 400
		if e.Code == protocol.ErrRateLimited {
			code = 429
		}
		writeJSON(w, code, map[string]string{"error": e.Msg, "code": e.Code})
		return
	}
	resp := map[string]any{"message_id": id}
	if req.TaskStatus != "" && req.Task != "" {
		t, e := s.H.MachineTaskUpdate(m, req.Task, req.TaskStatus, "", req.Ref)
		if e != nil {
			writeJSON(w, 409, map[string]any{"error": e.Msg, "code": e.Code, "message_id": id})
			return
		}
		resp["task"] = t
	}
	writeJSON(w, 200, resp)
}

var _ = strings.TrimSpace

func (s *Server) createTopic(w http.ResponseWriter, r *http.Request, ch *store.Channel) {
	var in struct {
		Title string          `json:"title"`
		Body  string          `json:"body"`
		Roles []hub.TopicRole `json:"roles"`
	}
	if !decode(w, r, &in) {
		return
	}
	tp, err := s.H.AdminCreateTopic(ch.ID, in.Title, in.Body, in.Roles)
	if err != nil {
		httpErr(w, storeStatus(err), err.Error())
		return
	}
	writeJSON(w, 201, tp)
}

func (s *Server) listTopics(w http.ResponseWriter, r *http.Request, ch *store.Channel) {
	ts, err := s.St.ListTopics(ch.ID)
	if err != nil {
		httpErr(w, 500, "store error")
		return
	}
	writeJSON(w, 200, ts)
}

func (s *Server) getTopic(w http.ResponseWriter, r *http.Request, ch *store.Channel) {
	tp, err := s.St.GetTopic(ch.ID, r.PathValue("id"), true)
	if err != nil {
		httpErr(w, storeStatus(err), err.Error())
		return
	}
	writeJSON(w, 200, tp)
}

func (s *Server) replyTopic(w http.ResponseWriter, r *http.Request, ch *store.Channel) {
	var in struct {
		Body    string   `json:"body"`
		To      []string `json:"to"`
		Approve string   `json:"approve"`
	}
	if !decode(w, r, &in) {
		return
	}
	n, err := s.H.AdminReply(ch.ID, r.PathValue("id"), in.Body, in.To, in.Approve)
	if err != nil {
		httpErr(w, storeStatus(err), err.Error())
		return
	}
	writeJSON(w, 201, map[string]int{"sent_to": n})
}

func (s *Server) patchTopic(w http.ResponseWriter, r *http.Request, ch *store.Channel) {
	var in struct {
		Status string `json:"status"`
	}
	if !decode(w, r, &in) {
		return
	}
	if err := s.H.AdminSetTopicStatus(ch.ID, r.PathValue("id"), in.Status); err != nil {
		httpErr(w, storeStatus(err), err.Error())
		return
	}
	tp, _ := s.St.GetTopic(ch.ID, r.PathValue("id"), false)
	writeJSON(w, 200, tp)
}
