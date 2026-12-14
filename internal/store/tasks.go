package store

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"sort"

	"agentnet/internal/protocol"
	"agentnet/internal/tasks"
)

func (s *Store) loadTasks(q interface {
	Query(string, ...any) (*sql.Rows, error)
}, channelID string) ([]protocol.Task, error) {
	rows, err := q.Query(`SELECT id,title,owner_role,priority,status,ref_json,note,updated_at,topic_id FROM tasks WHERE channel_id=? ORDER BY id`, channelID)
	if err != nil {
		return nil, err
	}
	var out []protocol.Task
	idx := map[string]int{}
	for rows.Next() {
		var t protocol.Task
		var ref, note, topic sql.NullString
		if err := rows.Scan(&t.ID, &t.Title, &t.OwnerRole, &t.Priority, &t.Status, &ref, &note, &t.UpdatedAt, &topic); err != nil {
			rows.Close()
			return nil, err
		}
		if ref.Valid {
			_ = json.Unmarshal([]byte(ref.String), &t.Ref)
		}
		t.Note = note.String
		t.Topic = topic.String
		t.DependsOn = []string{}
		idx[t.ID] = len(out)
		out = append(out, t)
	}
	rows.Close()
	drows, err := q.Query(`SELECT task_id,depends_on FROM task_deps WHERE channel_id=? ORDER BY depends_on`, channelID)
	if err != nil {
		return nil, err
	}
	defer drows.Close()
	for drows.Next() {
		var a, b string
		_ = drows.Scan(&a, &b)
		if i, ok := idx[a]; ok {
			out[i].DependsOn = append(out[i].DependsOn, b)
		}
	}
	return out, drows.Err()
}

func (s *Store) ListTasks(channelID string) ([]protocol.Task, error) {
	return s.loadTasks(s.db, channelID)
}

func (s *Store) GetTask(channelID, id string) (*protocol.Task, error) {
	all, err := s.ListTasks(channelID)
	if err != nil {
		return nil, err
	}
	for i := range all {
		if all[i].ID == id {
			return &all[i], nil
		}
	}
	return nil, ErrNotFound
}

func depMap(all []protocol.Task) map[string][]string {
	m := map[string][]string{}
	for _, t := range all {
		m[t.ID] = t.DependsOn
	}
	return m
}

// CreateTask inserts a task; it starts ready when every dependency is done.
func (s *Store) CreateTask(channelID string, t protocol.Task) (*protocol.Task, error) {
	if !protocol.ValidTaskID(t.ID) || t.Title == "" || !protocol.ValidRole(t.OwnerRole) {
		return nil, fmt.Errorf("%w: id, title and owner_role are required and must be well-formed", ErrInvalid)
	}
	all, err := s.ListTasks(channelID)
	if err != nil {
		return nil, err
	}
	status := map[string]string{}
	for _, x := range all {
		if x.ID == t.ID {
			return nil, fmt.Errorf("%w: task %s exists", ErrConflict, t.ID)
		}
		status[x.ID] = x.Status
	}
	var depStatus []string
	seen := map[string]bool{}
	deps := []string{}
	for _, d := range t.DependsOn {
		if d == t.ID {
			return nil, fmt.Errorf("%w: task depends on itself", ErrConflict)
		}
		st, ok := status[d]
		if !ok {
			return nil, fmt.Errorf("%w: unknown dependency %s", ErrInvalid, d)
		}
		if !seen[d] {
			seen[d] = true
			deps = append(deps, d)
			depStatus = append(depStatus, st)
		}
	}
	t.DependsOn = deps
	t.Status = tasks.InitialStatus(depStatus)
	now := s.unix()
	tx, err := s.db.Begin()
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	var readyAt any
	if t.Status == protocol.StatusReady {
		readyAt = now
	}
	if _, err := tx.Exec(`INSERT INTO tasks(id,channel_id,title,owner_role,priority,status,ready_at,updated_at,topic_id) VALUES(?,?,?,?,?,?,?,?,?)`,
		t.ID, channelID, t.Title, t.OwnerRole, t.Priority, t.Status, readyAt, now, nullStr(t.Topic)); err != nil {
		return nil, err
	}
	for _, d := range deps {
		if _, err := tx.Exec(`INSERT INTO task_deps(channel_id,task_id,depends_on) VALUES(?,?,?)`, channelID, t.ID, d); err != nil {
			return nil, err
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	t.UpdatedAt = now
	return &t, nil
}

// SetTaskStatus writes status/note/ref unconditionally; callers validate.
func (s *Store) SetTaskStatus(channelID, id, status, note string, ref *protocol.Ref) error {
	var refJSON any
	if !ref.Empty() {
		b, _ := json.Marshal(ref)
		refJSON = string(b)
	}
	var readyAt any
	q := `UPDATE tasks SET status=?, note=COALESCE(NULLIF(?,''),note), ref_json=COALESCE(?,ref_json), updated_at=?`
	args := []any{status, note, refJSON, s.unix()}
	if status == protocol.StatusReady {
		readyAt = s.unix()
		q += `, ready_at=?`
		args = append(args, readyAt)
	}
	q += ` WHERE channel_id=? AND id=?`
	args = append(args, channelID, id)
	r, err := s.db.Exec(q, args...)
	if err != nil {
		return err
	}
	if n, _ := r.RowsAffected(); n == 0 {
		return ErrNotFound
	}
	return nil
}

// PatchTask edits title, owner, priority and/or dependencies (admin).
type TaskPatch struct {
	Title     *string   `json:"title"`
	OwnerRole *string   `json:"owner_role"`
	Priority  *int      `json:"priority"`
	DependsOn *[]string `json:"depends_on"`
	Status    *string   `json:"status"`
	Note      *string   `json:"note"`
}

func (s *Store) PatchTask(channelID, id string, p TaskPatch) (*protocol.Task, error) {
	all, err := s.ListTasks(channelID)
	if err != nil {
		return nil, err
	}
	var cur *protocol.Task
	for i := range all {
		if all[i].ID == id {
			cur = &all[i]
		}
	}
	if cur == nil {
		return nil, ErrNotFound
	}
	if p.Title != nil {
		cur.Title = *p.Title
	}
	if p.OwnerRole != nil {
		if !protocol.ValidRole(*p.OwnerRole) {
			return nil, fmt.Errorf("%w: bad owner_role", ErrInvalid)
		}
		cur.OwnerRole = *p.OwnerRole
	}
	if p.Priority != nil {
		cur.Priority = *p.Priority
	}
	if p.Note != nil {
		cur.Note = *p.Note
	}
	if p.Status != nil {
		switch *p.Status {
		case protocol.StatusBlocked, protocol.StatusReady, protocol.StatusInProgress, protocol.StatusDone, protocol.StatusFailed, protocol.StatusWaiting:
			cur.Status = *p.Status
		default:
			return nil, fmt.Errorf("%w: bad status", ErrInvalid)
		}
	}
	status := map[string]string{}
	for _, x := range all {
		status[x.ID] = x.Status
	}
	if p.DependsOn != nil {
		deps := []string{}
		seen := map[string]bool{}
		for _, d := range *p.DependsOn {
			if _, ok := status[d]; !ok || d == id {
				return nil, fmt.Errorf("%w: bad dependency %s", ErrConflict, d)
			}
			if !seen[d] {
				seen[d] = true
				deps = append(deps, d)
			}
		}
		sort.Strings(deps)
		cur.DependsOn = deps
		dm := depMap(all)
		dm[id] = deps
		if c := tasks.FindCycle(dm); c != nil {
			return nil, fmt.Errorf("%w: dependency cycle %v", ErrConflict, c)
		}
		if p.Status == nil && cur.Status != protocol.StatusDone && cur.Status != protocol.StatusInProgress && cur.Status != protocol.StatusWaiting {
			var ds []string
			for _, d := range deps {
				ds = append(ds, status[d])
			}
			cur.Status = tasks.InitialStatus(ds)
		}
	}
	tx, err := s.db.Begin()
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	var readyAt any
	if cur.Status == protocol.StatusReady {
		readyAt = s.unix()
	}
	if _, err := tx.Exec(`UPDATE tasks SET title=?,owner_role=?,priority=?,status=?,note=NULLIF(?,''),ready_at=COALESCE(?,ready_at),updated_at=? WHERE channel_id=? AND id=?`,
		cur.Title, cur.OwnerRole, cur.Priority, cur.Status, cur.Note, readyAt, s.unix(), channelID, id); err != nil {
		return nil, err
	}
	if p.DependsOn != nil {
		if _, err := tx.Exec(`DELETE FROM task_deps WHERE channel_id=? AND task_id=?`, channelID, id); err != nil {
			return nil, err
		}
		for _, d := range cur.DependsOn {
			if _, err := tx.Exec(`INSERT INTO task_deps(channel_id,task_id,depends_on) VALUES(?,?,?)`, channelID, id, d); err != nil {
				return nil, err
			}
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return s.GetTask(channelID, id)
}

func (s *Store) DeleteTask(channelID, id string) error {
	all, err := s.ListTasks(channelID)
	if err != nil {
		return err
	}
	found := false
	for _, t := range all {
		if t.ID == id {
			found = true
		}
		for _, d := range t.DependsOn {
			if d == id {
				return fmt.Errorf("%w: task %s is a dependency of %s", ErrConflict, id, t.ID)
			}
		}
	}
	if !found {
		return ErrNotFound
	}
	if _, err := s.db.Exec(`DELETE FROM task_deps WHERE channel_id=? AND task_id=?`, channelID, id); err != nil {
		return err
	}
	_, err = s.db.Exec(`DELETE FROM tasks WHERE channel_id=? AND id=?`, channelID, id)
	return err
}
