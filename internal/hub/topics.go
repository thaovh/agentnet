package hub

import (
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"agentnet/internal/protocol"
	"agentnet/internal/store"
	"agentnet/internal/tasks"
)

const (
	maxTopicRoles = 8
	briefThread   = 8 * 1024 // how much earlier conversation a wake-up brief carries
)

// TopicRole is one tagged role and the roles of the same topic it waits for.
type TopicRole struct {
	Role  string   `json:"role"`
	After []string `json:"after"`
}

func topicTaskID(topicID, role string) string { return topicID + "-" + role }

// AdminCreateTopic creates a topic and one task per tagged role.
func (h *Hub) AdminCreateTopic(channelID, title, body string, roles []TopicRole) (*protocol.Topic, error) {
	if len(roles) == 0 || len(roles) > maxTopicRoles {
		return nil, fmt.Errorf("%w: tag between 1 and %d roles", store.ErrInvalid, maxTopicRoles)
	}
	seen := map[string]bool{}
	deps := map[string][]string{}
	for _, r := range roles {
		if !protocol.ValidRole(r.Role) {
			return nil, fmt.Errorf("%w: bad role %q", store.ErrInvalid, r.Role)
		}
		if seen[r.Role] {
			return nil, fmt.Errorf("%w: role %s is tagged twice; a role has one task per topic", store.ErrInvalid, r.Role)
		}
		seen[r.Role] = true
	}
	for _, r := range roles {
		for _, a := range r.After {
			if !seen[a] || a == r.Role {
				return nil, fmt.Errorf("%w: %s cannot wait for %q", store.ErrInvalid, r.Role, a)
			}
		}
		deps[r.Role] = r.After
	}
	if c := tasks.FindCycle(deps); c != nil {
		return nil, fmt.Errorf("%w: order has a cycle %v", store.ErrConflict, c)
	}
	if bad, _ := protocol.FindSecret(title + "\n" + body); bad {
		return nil, fmt.Errorf("%w: the text looks like it contains a secret", store.ErrInvalid)
	}
	h.taskMu.Lock()
	defer h.taskMu.Unlock()
	tp, err := h.St.CreateTopic(channelID, title, body)
	if err != nil {
		return nil, err
	}
	// Create in dependency order.
	created := map[string]bool{}
	for len(created) < len(roles) {
		progress := false
		for _, r := range roles {
			if created[r.Role] {
				continue
			}
			ok := true
			var dep []string
			for _, a := range r.After {
				if !created[a] {
					ok = false
					break
				}
				dep = append(dep, topicTaskID(tp.ID, a))
			}
			if !ok {
				continue
			}
			if _, err := h.St.CreateTask(channelID, protocol.Task{ID: topicTaskID(tp.ID, r.Role), Title: fmt.Sprintf("%s (%s)", tp.Title, r.Role),
				OwnerRole: r.Role, DependsOn: dep, Topic: tp.ID}); err != nil {
				return nil, err
			}
			created[r.Role] = true
			progress = true
		}
		if !progress {
			return nil, fmt.Errorf("%w: cannot order the roles", store.ErrConflict)
		}
	}
	h.St.Audit(channelID, "admin", "topic_create", map[string]any{"topic": tp.ID, "title": tp.Title, "roles": roles})
	all, _ := h.St.ListTasks(channelID)
	for _, t := range all {
		if t.Topic == tp.ID && t.Status == protocol.StatusReady {
			h.emitReady(channelID, t, all)
		}
	}
	h.poke(channelID)
	return h.St.GetTopic(channelID, tp.ID, true)
}

// topicTask returns the machine's own task in the topic, or nil when its role is not tagged.
func (h *Hub) topicTask(channelID, topicID, role string) (*protocol.Topic, *protocol.Task) {
	tp, err := h.St.GetTopic(channelID, topicID, false)
	if err != nil {
		return nil, nil
	}
	for i := range tp.Tasks {
		if tp.Tasks[i].OwnerRole == role {
			return tp, &tp.Tasks[i]
		}
	}
	return nil, nil
}

// MachineTopicRead returns the topic and its thread to a tagged role.
func (h *Hub) MachineTopicRead(m *store.Machine, topicID string) (*protocol.Topic, *Err) {
	if !h.rateOK(m.ID + ":ctl") {
		return nil, perr(protocol.ErrRateLimited, "too many requests")
	}
	if tp, _ := h.topicTask(m.ChannelID, topicID, m.Role); tp == nil {
		return nil, perr(protocol.ErrNotFound, "no such topic %s", topicID) // also for an untagged role
	}
	tp, err := h.St.GetTopic(m.ChannelID, topicID, true)
	if err != nil {
		return nil, perr(protocol.ErrNotFound, "no such topic %s", topicID)
	}
	return tp, nil
}

func checkTopicText(body string) *Err {
	if body == "" || len(body) > protocol.MaxBody {
		return perr(protocol.ErrInvalid, "body must be 1 to %d bytes", protocol.MaxBody)
	}
	if bad, _ := protocol.FindSecret(body); bad {
		return perr(protocol.ErrSecret, "body looks like it contains a secret")
	}
	return nil
}

// MachineTopicPost records progress in the topic thread.
func (h *Hub) MachineTopicPost(m *store.Machine, topicID, body string) (string, *Err) {
	if e := checkTopicText(body); e != nil {
		return "", e
	}
	tp, t := h.topicTask(m.ChannelID, topicID, m.Role)
	if tp == nil {
		return "", perr(protocol.ErrNotFound, "no such topic %s", topicID)
	}
	if tp.Status != store.TopicOpen {
		return "", perr(protocol.ErrBadTransition, "topic %s is %s", topicID, tp.Status)
	}
	if !h.rateOK(m.ID) {
		return "", perr(protocol.ErrRateLimited, "more than %d messages per minute", h.Lim.Limits.MessagesPerMinute)
	}
	env, err := h.St.AddMessage(store.NewMsg{Env: protocol.Envelope{Channel: m.ChannelID, From: m.Role, To: []string{}, Type: protocol.TypeTopicPost,
		Task: t.ID, Topic: topicID, Body: body}})
	if err != nil {
		return "", perr(protocol.ErrInvalid, "store error")
	}
	h.poke(m.ChannelID)
	return env.ID, nil
}

// MachineTopicAsk puts a question to the admin. It does not block: the role's
// task moves to waiting and the agent is expected to end its turn.
func (h *Hub) MachineTopicAsk(m *store.Machine, topicID, question string) (string, *Err) {
	if e := checkTopicText(question); e != nil {
		return "", e
	}
	h.taskMu.Lock()
	defer h.taskMu.Unlock()
	tp, t := h.topicTask(m.ChannelID, topicID, m.Role)
	if tp == nil {
		return "", perr(protocol.ErrNotFound, "no such topic %s", topicID)
	}
	if tp.Status != store.TopicOpen {
		return "", perr(protocol.ErrBadTransition, "topic %s is %s", topicID, tp.Status)
	}
	if t.Status != protocol.StatusInProgress && t.Status != protocol.StatusReady {
		return "", perr(protocol.ErrBadTransition, "task %s is %s; ask while it is ready or in progress", t.ID, t.Status)
	}
	if h.St.CountTopicAsks(m.ChannelID, t.ID) >= h.Lim.Limits.MaxAsksPerTask {
		return "", perr(protocol.ErrAskLimit, "task %s already asked the admin %d times", t.ID, h.Lim.Limits.MaxAsksPerTask)
	}
	if !h.rateOK(m.ID) {
		return "", perr(protocol.ErrRateLimited, "more than %d messages per minute", h.Lim.Limits.MessagesPerMinute)
	}
	env, err := h.St.AddMessage(store.NewMsg{Env: protocol.Envelope{Channel: m.ChannelID, From: m.Role, To: []string{protocol.AdminRole},
		Type: protocol.TypeTopicAsk, Task: t.ID, Topic: topicID, Body: question}})
	if err != nil {
		return "", perr(protocol.ErrInvalid, "store error")
	}
	if err := h.St.SetTaskStatus(m.ChannelID, t.ID, protocol.StatusWaiting, "waiting for the admin", nil); err != nil {
		return "", perr(protocol.ErrInvalid, "store error")
	}
	h.St.Audit(m.ChannelID, m.Role, "topic_ask", map[string]any{"topic": topicID, "task": t.ID})
	h.notifyTask(m.ChannelID, t.ID)
	return env.ID, nil
}

// AdminReply writes the admin's answer or instruction into the thread and wakes
// the addressed roles. With no `to`, it goes to the roles that are waiting, or
// failing that to every role that still has work. approve may be
// protocol.ApproveDeployProduction and then needs one explicit role.
func (h *Hub) AdminReply(channelID, topicID, body string, to []string, approve string) (int, error) {
	if e := checkTopicText(body); e != nil {
		return 0, fmt.Errorf("%w: %s", store.ErrInvalid, e.Msg)
	}
	if approve != "" && approve != protocol.ApproveDeployProduction {
		return 0, fmt.Errorf("%w: unknown approval %q", store.ErrInvalid, approve)
	}
	h.taskMu.Lock()
	defer h.taskMu.Unlock()
	tp, err := h.St.GetTopic(channelID, topicID, false)
	if err != nil {
		return 0, err
	}
	if tp.Status != store.TopicOpen {
		return 0, fmt.Errorf("%w: topic is %s", store.ErrConflict, tp.Status)
	}
	byRole := map[string]protocol.Task{}
	for _, t := range tp.Tasks {
		byRole[t.OwnerRole] = t
	}
	var targets []string
	if len(to) > 0 {
		for _, r := range to {
			if _, ok := byRole[r]; !ok {
				return 0, fmt.Errorf("%w: role %q is not tagged in this topic", store.ErrInvalid, r)
			}
			targets = append(targets, r)
		}
	} else {
		for r, t := range byRole {
			if t.Status == protocol.StatusWaiting {
				targets = append(targets, r)
			}
		}
		if len(targets) == 0 {
			for r, t := range byRole {
				if t.Status == protocol.StatusReady || t.Status == protocol.StatusInProgress {
					targets = append(targets, r)
				}
			}
		}
	}
	sort.Strings(targets)
	if len(targets) == 0 {
		return 0, fmt.Errorf("%w: no role in this topic can take a message now", store.ErrConflict)
	}
	if approve != "" && len(targets) != 1 {
		return 0, fmt.Errorf("%w: an approval goes to exactly one role", store.ErrInvalid)
	}
	exp := time.Now().Add(time.Duration(h.Lim.Limits.NotifyTTLDays) * 24 * time.Hour).Unix()
	n := 0
	for _, r := range targets {
		t := byRole[r]
		machines, _ := h.St.MachinesByRole(channelID, r)
		var ids []string
		for _, mm := range machines {
			ids = append(ids, mm.ID)
		}
		env, err := h.St.AddMessage(store.NewMsg{Env: protocol.Envelope{Channel: channelID, From: protocol.AdminRole, To: []string{r}, Type: protocol.TypeAdmin,
			Task: t.ID, Topic: topicID, Body: body, Approve: approve}, Recipients: ids, ExpiresAt: exp})
		if err != nil {
			return n, err
		}
		if t.Status == protocol.StatusWaiting {
			_ = h.St.SetTaskStatus(channelID, t.ID, protocol.StatusInProgress, "", nil)
			h.notifyTask(channelID, t.ID)
		}
		for _, id := range ids {
			h.deliver(id, env)
		}
		n++
	}
	h.St.Audit(channelID, "admin", "topic_reply", map[string]any{"topic": topicID, "to": targets, "approve": approve})
	h.poke(channelID)
	return n, nil
}

// AdminSetTopicStatus closes (or reopens) a topic.
func (h *Hub) AdminSetTopicStatus(channelID, topicID, status string) error {
	if status != store.TopicClosed && status != store.TopicOpen {
		return fmt.Errorf("%w: status must be open or closed", store.ErrInvalid)
	}
	h.taskMu.Lock()
	defer h.taskMu.Unlock()
	if err := h.St.SetTopicStatus(channelID, topicID, status); err != nil {
		return err
	}
	h.St.Audit(channelID, "admin", "topic_status", map[string]any{"topic": topicID, "status": status})
	h.checkTopic(channelID, topicID)
	h.poke(channelID)
	return nil
}

// checkTopic marks an open topic done once all of its tasks are done. Caller holds taskMu.
func (h *Hub) checkTopic(channelID, topicID string) {
	if topicID == "" {
		return
	}
	tp, err := h.St.GetTopic(channelID, topicID, false)
	if err != nil || tp.Status != store.TopicOpen || len(tp.Tasks) == 0 {
		return
	}
	for _, t := range tp.Tasks {
		if t.Status != protocol.StatusDone {
			return
		}
	}
	if h.St.SetTopicStatus(channelID, topicID, store.TopicDone) == nil {
		h.St.Audit(channelID, "relay", "topic_done", map[string]any{"topic": topicID})
	}
}

// emitBrief sends the admin's brief for a topic task to the owning machines.
func (h *Hub) emitBrief(channelID string, t protocol.Task, machineIDs []string) {
	tp, err := h.St.GetTopic(channelID, t.Topic, true)
	if err != nil {
		return
	}
	var b strings.Builder
	fmt.Fprintf(&b, "Topic %s: %s\n\n%s\n", tp.ID, tp.Title, tp.Body)
	var thread strings.Builder
	for i := len(tp.Thread) - 1; i >= 0; i-- {
		m := tp.Thread[i]
		if m.From != protocol.AdminRole {
			// The brief is delivered as an <admin-message>, so it holds only what the
			// admin wrote. What other roles posted or asked is read with topic_read,
			// where it arrives as data.
			continue
		}
		line := fmt.Sprintf("[%s] %s: %s\n", m.Type, m.From, m.Body)
		if thread.Len()+len(line) > briefThread {
			break
		}
		thread.WriteString(line)
	}
	if thread.Len() > 0 {
		// thread was built newest first; flip the lines back into order
		lines := strings.Split(strings.TrimRight(thread.String(), "\n"), "\n")
		for i, j := 0, len(lines)-1; i < j; i, j = i+1, j-1 {
			lines[i], lines[j] = lines[j], lines[i]
		}
		b.WriteString("\nEarlier admin messages in this topic (other roles' posts: topic_read):\n" + strings.Join(lines, "\n") + "\n")
	}
	body := b.String()
	if len(body) > protocol.MaxBody {
		body = protocol.TruncateUTF8(body, protocol.MaxBody)
	}
	exp := time.Now().Add(time.Duration(h.Lim.Limits.NotifyTTLDays) * 24 * time.Hour).Unix()
	env, err := h.St.AddMessage(store.NewMsg{Env: protocol.Envelope{Channel: channelID, From: protocol.AdminRole, To: []string{t.OwnerRole},
		Type: protocol.TypeAdmin, Task: t.ID, Topic: t.Topic, Body: body}, Recipients: machineIDs, ExpiresAt: exp})
	if err != nil {
		return
	}
	for _, id := range machineIDs {
		h.deliver(id, env)
	}
}

var _ = errors.New
