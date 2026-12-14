package web

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"embed"
	"encoding/hex"
	"fmt"
	"html/template"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"

	"agentnet/internal/auth"
	"agentnet/internal/hub"
	"agentnet/internal/protocol"
	"agentnet/internal/store"
	"agentnet/internal/tasks"
)

//go:embed assets/*
var assets embed.FS

var tpl = template.Must(template.New("").Funcs(template.FuncMap{
	"ts": func(u int64) string {
		if u == 0 {
			return "—"
		}
		return time.Unix(u, 0).Format("15:04:05 02/01")
	},
	"join": func(s []string) string { return strings.Join(s, ", ") },
}).ParseFS(assets, "assets/*.html"))

type session struct {
	channelID, csrf string
	adminHash       string // hash of the admin token that opened this session
	expires         time.Time
}

type sessions struct {
	mu sync.Mutex
	m  map[string]*session
}

func newSessions() *sessions { return &sessions{m: map[string]*session{}} }

func randHex(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func (s *sessions) create(channelID, adminHash string) (string, *session) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	for k, v := range s.m {
		if now.After(v.expires) {
			delete(s.m, k)
		}
	}
	id := randHex(32)
	ss := &session{channelID: channelID, adminHash: adminHash, csrf: randHex(16), expires: now.Add(12 * time.Hour)}
	s.m[id] = ss
	return id, ss
}

func (s *sessions) get(id string) *session {
	s.mu.Lock()
	defer s.mu.Unlock()
	ss := s.m[id]
	if ss == nil || time.Now().After(ss.expires) {
		delete(s.m, id)
		return nil
	}
	return ss
}

func (s *sessions) drop(id string) { s.mu.Lock(); delete(s.m, id); s.mu.Unlock() }

const cookieName = "agentnet_session"

func (s *Server) dashboardRoutes(mux *http.ServeMux) {
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) { http.Redirect(w, r, "/dashboard", http.StatusSeeOther) })
	mux.HandleFunc("GET /dashboard", s.dashPage)
	mux.HandleFunc("POST /dashboard/login", s.dashLogin)
	mux.HandleFunc("POST /dashboard/logout", s.dashAuth(s.dashLogout))
	mux.HandleFunc("GET /dashboard/fragment", s.dashAuth(s.dashFragment))
	mux.HandleFunc("GET /dashboard/ws", s.dashAuth(s.dashWS))
	mux.HandleFunc("POST /dashboard/task/{id}", s.dashAuth(s.dashTask))
	mux.HandleFunc("POST /dashboard/revoke/{id}", s.dashAuth(s.dashRevoke))
	mux.HandleFunc("GET /dashboard/topics", s.dashAuth(s.dashTopics))
	mux.HandleFunc("POST /dashboard/topics", s.dashAuth(s.dashTopicNew))
	mux.HandleFunc("GET /dashboard/topic/{id}", s.dashAuth(s.dashTopic))
	mux.HandleFunc("POST /dashboard/topic/{id}/reply", s.dashAuth(s.dashTopicReply))
	mux.HandleFunc("POST /dashboard/topic/{id}/close", s.dashAuth(s.dashTopicClose))
	mux.HandleFunc("GET /dashboard/app.js", asset("assets/app.js", "text/javascript; charset=utf-8"))
	mux.HandleFunc("GET /dashboard/style.css", asset("assets/style.css", "text/css; charset=utf-8"))
}

func asset(name, ctype string) http.HandlerFunc {
	b, _ := assets.ReadFile(name)
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", ctype)
		_, _ = w.Write(b)
	}
}

type dashHandler func(w http.ResponseWriter, r *http.Request, ss *session)

func (s *Server) sessionOf(r *http.Request) *session {
	c, err := r.Cookie(cookieName)
	if err != nil {
		return nil
	}
	ss := s.sess.get(c.Value)
	if ss == nil {
		return nil
	}
	// A reset of the admin token ends every dashboard session it did not create.
	if ch, err := s.St.ChannelByID(ss.channelID); err != nil || ch.AdminHash != ss.adminHash {
		s.sess.drop(c.Value)
		return nil
	}
	return ss
}

func (s *Server) dashAuth(next dashHandler) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ss := s.sessionOf(r)
		if ss == nil {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		if r.Method == http.MethodPost {
			if err := r.ParseForm(); err != nil || subtle.ConstantTimeCompare([]byte(r.PostFormValue("csrf")), []byte(ss.csrf)) != 1 {
				http.Error(w, "bad csrf token", http.StatusForbidden)
				return
			}
		}
		next(w, r, ss)
	}
}

func (s *Server) dashPage(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	ss := s.sessionOf(r)
	if ss == nil {
		_ = tpl.ExecuteTemplate(w, "login.html", nil)
		return
	}
	ch, err := s.St.ChannelByID(ss.channelID)
	if err != nil {
		http.Error(w, "channel gone", 500)
		return
	}
	_ = tpl.ExecuteTemplate(w, "page.html", map[string]any{"Channel": ch.Name, "CSRF": ss.csrf})
}

func (s *Server) dashLogin(w http.ResponseWriter, r *http.Request) {
	if !s.loginRL.allow("login:" + s.clientIP(r)) {
		http.Error(w, "too many attempts", 429)
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, 4096)
	if err := r.ParseForm(); err != nil {
		http.Error(w, "bad request", 400)
		return
	}
	ch, err := s.St.ChannelByAdminToken(strings.TrimSpace(r.PostFormValue("token")))
	if err != nil {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.WriteHeader(http.StatusUnauthorized)
		_ = tpl.ExecuteTemplate(w, "login.html", map[string]any{"Error": "Sai token quản trị"})
		return
	}
	id, _ := s.sess.create(ch.ID, ch.AdminHash)
	http.SetCookie(w, &http.Cookie{Name: cookieName, Value: id, Path: "/", HttpOnly: true, Secure: s.TLS, SameSite: http.SameSiteStrictMode, MaxAge: 12 * 3600})
	s.St.Audit(ch.ID, "admin", "dashboard_login", map[string]any{"ip": s.clientIP(r)})
	http.Redirect(w, r, "/dashboard", http.StatusSeeOther)
}

func (s *Server) dashLogout(w http.ResponseWriter, r *http.Request, ss *session) {
	if c, err := r.Cookie(cookieName); err == nil {
		s.sess.drop(c.Value)
	}
	http.SetCookie(w, &http.Cookie{Name: cookieName, Value: "", Path: "/", MaxAge: -1})
	http.Redirect(w, r, "/dashboard", http.StatusSeeOther)
}

type taskRow struct {
	protocol.Task
	Note2    string
	Waiting  []string
	Alert    string
	OwnerOn  bool
	Stuck    bool
	DepsText string
}

type fragData struct {
	CSRF     string
	Machines []machineView
	Tasks    []taskRow
	Alerts   []string
	Messages []protocol.Envelope
	Audit    []store.AuditRow
	Now      int64
}

func (s *Server) buildFragment(ss *session) fragData {
	ch, _ := s.St.ChannelByID(ss.channelID)
	d := fragData{CSRF: ss.csrf, Now: time.Now().Unix()}
	d.Machines = s.machineViews(ss.channelID)
	online := map[string]bool{}
	for _, m := range d.Machines {
		online[m.Role] = m.Online
	}
	all, _ := s.St.ListTasks(ss.channelID)
	byID := map[string]protocol.Task{}
	for _, t := range all {
		byID[t.ID] = t
	}
	stale := int64(s.Cfg.Limits.ReadyStaleMin) * 60
	for _, t := range all {
		row := taskRow{Task: t, OwnerOn: online[t.OwnerRole], DepsText: strings.Join(t.DependsOn, ",")}
		switch t.Status {
		case protocol.StatusFailed:
			row.Alert = "thất bại"
			row.Stuck = true
			if ds := tasks.Downstream(all, t.ID); len(ds) > 0 {
				d.Alerts = append(d.Alerts, fmt.Sprintf("Việc %s thất bại ở %s; đang chặn: %s", t.ID, t.OwnerRole, strings.Join(ds, ", ")))
			} else {
				d.Alerts = append(d.Alerts, fmt.Sprintf("Việc %s thất bại ở %s", t.ID, t.OwnerRole))
			}
		case protocol.StatusBlocked:
			for _, dep := range t.DependsOn {
				if x := byID[dep]; x.Status != protocol.StatusDone {
					state := x.Status
					if x.Status != protocol.StatusFailed && !online[x.OwnerRole] {
						state += ", " + x.OwnerRole + " offline"
					}
					row.Waiting = append(row.Waiting, fmt.Sprintf("%s (%s/%s)", dep, x.OwnerRole, state))
				}
			}
		case protocol.StatusReady:
			if !row.OwnerOn {
				row.Alert = "máy " + t.OwnerRole + " offline"
				row.Stuck = true
			} else if stale > 0 && d.Now-t.UpdatedAt > stale {
				row.Alert = fmt.Sprintf("sẵn sàng quá %d phút chưa được nhận", s.Cfg.Limits.ReadyStaleMin)
				row.Stuck = true
			}
			if row.Stuck {
				d.Alerts = append(d.Alerts, fmt.Sprintf("Việc %s kẹt: %s", t.ID, row.Alert))
			}
		case protocol.StatusWaiting:
			row.Alert = "chờ admin trả lời"
			if waitMin := (d.Now - t.UpdatedAt) / 60; waitMin >= 240 {
				row.Alert = fmt.Sprintf("chờ admin trả lời %d giờ", waitMin/60)
				row.Stuck = true
			}
			d.Alerts = append(d.Alerts, fmt.Sprintf("Việc %s (%s) %s: xem topic %s", t.ID, t.OwnerRole, row.Alert, t.Topic))
		case protocol.StatusInProgress:
			if !row.OwnerOn {
				row.Alert = "máy " + t.OwnerRole + " offline khi đang làm"
				row.Stuck = true
				d.Alerts = append(d.Alerts, fmt.Sprintf("Việc %s kẹt: %s", t.ID, row.Alert))
			}
		}
		d.Tasks = append(d.Tasks, row)
	}
	sort.SliceStable(d.Tasks, func(i, j int) bool { return d.Tasks[i].ID < d.Tasks[j].ID })
	msgs, _ := s.St.ListMessages(ss.channelID, "", 5000)
	if len(msgs) > 40 {
		msgs = msgs[len(msgs)-40:]
	}
	for i, j := 0, len(msgs)-1; i < j; i, j = i+1, j-1 {
		msgs[i], msgs[j] = msgs[j], msgs[i]
	}
	d.Messages = s.wireEnvs(ch, msgs)
	d.Audit, _ = s.St.ListAudit(ss.channelID, 15)
	return d
}

func (s *Server) dashFragment(w http.ResponseWriter, r *http.Request, ss *session) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	_ = tpl.ExecuteTemplate(w, "fragment.html", s.buildFragment(ss))
}

func (s *Server) dashWS(w http.ResponseWriter, r *http.Request, ss *session) {
	ws, err := websocket.Accept(w, r, nil) // same-origin enforced by default
	if err != nil {
		return
	}
	defer ws.CloseNow()
	ctx := ws.CloseRead(context.Background())
	ch, unsub := s.H.Subscribe(ss.channelID)
	defer unsub()
	tick := time.NewTicker(20 * time.Second)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ch:
			time.Sleep(150 * time.Millisecond) // coalesce bursts
		case <-tick.C:
		}
		wctx, c := context.WithTimeout(ctx, 5*time.Second)
		err := ws.Write(wctx, websocket.MessageText, []byte("refresh"))
		c()
		if err != nil {
			return
		}
	}
}

func (s *Server) dashTask(w http.ResponseWriter, r *http.Request, ss *session) {
	id := r.PathValue("id")
	var p store.TaskPatch
	if v := strings.TrimSpace(r.PostFormValue("owner_role")); v != "" {
		p.OwnerRole = &v
	}
	if v := r.PostFormValue("priority"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			p.Priority = &n
		}
	}
	if r.PostFormValue("deps_present") != "" {
		deps := []string{}
		for _, d := range strings.Split(r.PostFormValue("depends_on"), ",") {
			if d = strings.TrimSpace(d); d != "" {
				deps = append(deps, d)
			}
		}
		p.DependsOn = &deps
	}
	if v := r.PostFormValue("status"); v != "" {
		p.Status = &v
	}
	if _, err := s.H.AdminPatchTask(ss.channelID, id, p); err != nil {
		http.Error(w, err.Error(), storeStatus(err))
		return
	}
	http.Redirect(w, r, "/dashboard", http.StatusSeeOther)
}

func (s *Server) dashRevoke(w http.ResponseWriter, r *http.Request, ss *session) {
	id := r.PathValue("id")
	if err := s.St.Revoke(ss.channelID, id); err != nil {
		http.Error(w, "machine not found", 404)
		return
	}
	s.H.Disconnect(id, protocol.CloseUnauthorized, "revoked")
	s.St.Audit(ss.channelID, "admin", "revoke", map[string]any{"machine": id})
	s.H.Poke(ss.channelID)
	http.Redirect(w, r, "/dashboard", http.StatusSeeOther)
}

var _ = auth.Hash

// ---- topics ----

func (s *Server) topicPage(w http.ResponseWriter, ss *session, name string, data map[string]any, status int) {
	ch, _ := s.St.ChannelByID(ss.channelID)
	data["Channel"], data["CSRF"] = ch.Name, ss.csrf
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = tpl.ExecuteTemplate(w, name, data)
}

func (s *Server) dashTopicsList(w http.ResponseWriter, ss *session, msg string, form map[string]string, status int) {
	ts, _ := s.St.ListTopics(ss.channelID)
	var roles []string
	for _, m := range s.machineViews(ss.channelID) {
		roles = append(roles, m.Role)
	}
	s.topicPage(w, ss, "topics.html", map[string]any{"Topics": ts, "Error": msg, "RoleHint": strings.Join(roles, ",")}, status)
}

func (s *Server) dashTopics(w http.ResponseWriter, r *http.Request, ss *session) {
	s.dashTopicsList(w, ss, "", nil, 200)
}

func (s *Server) dashTopicNew(w http.ResponseWriter, r *http.Request, ss *session) {
	order := map[string][]string{}
	for _, part := range strings.Split(r.PostFormValue("after"), ",") {
		if part = strings.TrimSpace(part); part == "" {
			continue
		}
		role, deps, ok := strings.Cut(part, "=")
		if !ok {
			s.dashTopicsList(w, ss, "Thứ tự phải có dạng vai trò=vai trò+vai trò", nil, 400)
			return
		}
		order[strings.TrimSpace(role)] = strings.Split(deps, "+")
	}
	var roles []hub.TopicRole
	for _, role := range strings.Split(r.PostFormValue("roles"), ",") {
		if role = strings.TrimSpace(role); role != "" {
			var after []string
			for _, a := range order[role] {
				after = append(after, strings.TrimSpace(a))
			}
			roles = append(roles, hub.TopicRole{Role: role, After: after})
		}
	}
	tp, err := s.H.AdminCreateTopic(ss.channelID, r.PostFormValue("title"), r.PostFormValue("body"), roles)
	if err != nil {
		s.dashTopicsList(w, ss, err.Error(), nil, storeStatus(err))
		return
	}
	http.Redirect(w, r, "/dashboard/topic/"+tp.ID, http.StatusSeeOther)
}

func (s *Server) showTopic(w http.ResponseWriter, ss *session, id, msg string, status int) {
	tp, err := s.St.GetTopic(ss.channelID, id, true)
	if err != nil {
		http.Error(w, "topic not found", 404)
		return
	}
	s.topicPage(w, ss, "topic.html", map[string]any{"T": tp, "Error": msg}, status)
}

func (s *Server) dashTopic(w http.ResponseWriter, r *http.Request, ss *session) {
	s.showTopic(w, ss, r.PathValue("id"), "", 200)
}

func (s *Server) dashTopicReply(w http.ResponseWriter, r *http.Request, ss *session) {
	id := r.PathValue("id")
	var to []string
	for _, t := range strings.Split(r.PostFormValue("to"), ",") {
		if t = strings.TrimSpace(t); t != "" {
			to = append(to, t)
		}
	}
	if _, err := s.H.AdminReply(ss.channelID, id, r.PostFormValue("body"), to, r.PostFormValue("approve")); err != nil {
		s.showTopic(w, ss, id, err.Error(), storeStatus(err))
		return
	}
	http.Redirect(w, r, "/dashboard/topic/"+id, http.StatusSeeOther)
}

func (s *Server) dashTopicClose(w http.ResponseWriter, r *http.Request, ss *session) {
	id := r.PathValue("id")
	if err := s.H.AdminSetTopicStatus(ss.channelID, id, store.TopicClosed); err != nil {
		s.showTopic(w, ss, id, err.Error(), storeStatus(err))
		return
	}
	http.Redirect(w, r, "/dashboard/topic/"+id, http.StatusSeeOther)
}
