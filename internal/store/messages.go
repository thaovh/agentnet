package store

import (
	"database/sql"
	"encoding/json"
	"strings"

	"agentnet/internal/protocol"
)

type NewMsg struct {
	Env        protocol.Envelope // ID, Sent are assigned here
	Recipients []string          // machine ids
	ExpiresAt  int64
	// Optional idempotency key from the sending machine.
	SenderMachine string
	ClientMsgID   string
}

// AddMessage stores a message and one delivery row per recipient atomically.
func (s *Store) AddMessage(n NewMsg) (protocol.Envelope, error) {
	env := n.Env
	env.ID = s.newID()
	now := s.unix()
	env.Sent = now
	toJSON, _ := json.Marshal(env.To)
	var refJSON any
	if !env.Ref.Empty() {
		b, _ := json.Marshal(env.Ref)
		refJSON = string(b)
	}
	var replyTo any
	if env.ReplyTo != nil {
		replyTo = *env.ReplyTo
	}
	var exp any
	if n.ExpiresAt > 0 {
		exp = n.ExpiresAt
	}
	tx, err := s.db.Begin()
	if err != nil {
		return env, err
	}
	defer tx.Rollback()
	if _, err := tx.Exec(`INSERT INTO messages(id,channel_id,from_role,to_json,type,reply_to,task_id,hops,body,ref_json,expires_at,created_at,topic_id,approve) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		env.ID, env.Channel, env.From, string(toJSON), env.Type, replyTo, nullStr(env.Task), env.Hops, env.Body, refJSON, exp, now, nullStr(env.Topic), nullStr(env.Approve)); err != nil {
		return env, err
	}
	for _, mid := range n.Recipients {
		if _, err := tx.Exec(`INSERT INTO deliveries(message_id,machine_id,status) VALUES(?,?,'pending')`, env.ID, mid); err != nil {
			return env, err
		}
	}
	if n.ClientMsgID != "" {
		if _, err := tx.Exec(`INSERT INTO client_msgs(machine_id,client_msg_id,message_id) VALUES(?,?,?)`, n.SenderMachine, n.ClientMsgID, env.ID); err != nil {
			return env, err
		}
	}
	return env, tx.Commit()
}

func nullStr(s string) any {
	if s == "" {
		return nil
	}
	return s
}

func (s *Store) ClientMsg(machineID, clientMsgID string) (string, bool) {
	var id string
	if err := s.db.QueryRow(`SELECT message_id FROM client_msgs WHERE machine_id=? AND client_msg_id=?`, machineID, clientMsgID).Scan(&id); err != nil {
		return "", false
	}
	return id, true
}

const msgCols = `m.id,m.channel_id,m.from_role,m.to_json,m.type,m.reply_to,m.task_id,m.hops,m.body,m.ref_json,m.created_at,m.topic_id,m.approve`

func scanEnv(row interface{ Scan(...any) error }) (protocol.Envelope, error) {
	var e protocol.Envelope
	var to string
	var rt, task, ref, topic, appr sql.NullString
	if err := row.Scan(&e.ID, &e.Channel, &e.From, &to, &e.Type, &rt, &task, &e.Hops, &e.Body, &ref, &e.Sent, &topic, &appr); err != nil {
		return e, err
	}
	_ = json.Unmarshal([]byte(to), &e.To)
	if rt.Valid {
		v := rt.String
		e.ReplyTo = &v
	}
	e.Task = task.String
	e.Topic, e.Approve = topic.String, appr.String
	if ref.Valid {
		_ = json.Unmarshal([]byte(ref.String), &e.Ref)
	}
	return e, nil
}

func (s *Store) Message(id string) (*protocol.Envelope, error) {
	e, err := scanEnv(s.db.QueryRow(`SELECT `+msgCols+` FROM messages m WHERE m.id=?`, id))
	if err != nil {
		return nil, ErrNotFound
	}
	return &e, nil
}

// ChannelName resolves the channel id stored in envelopes to the public name.
func (s *Store) ListMessages(channelID, after string, limit int) ([]protocol.Envelope, error) {
	rows, err := s.db.Query(`SELECT `+msgCols+` FROM messages m WHERE m.channel_id=? AND m.id>? ORDER BY m.id LIMIT ?`, channelID, after, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []protocol.Envelope
	for rows.Next() {
		e, err := scanEnv(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

// OpenDeliveries returns messages still owed to a machine, ordered by id.
// At most limit rows are returned so a huge backlog is fed in batches.
func (s *Store) OpenDeliveries(machineID string, limit int) ([]protocol.Envelope, error) {
	return s.deliveriesIn(machineID, limit, `'pending','sent'`)
}

// PendingFor returns deliveries that were never sent on any connection yet.
func (s *Store) PendingFor(machineID string, limit int) ([]protocol.Envelope, error) {
	return s.deliveriesIn(machineID, limit, `'pending'`)
}

func (s *Store) deliveriesIn(machineID string, limit int, statuses string) ([]protocol.Envelope, error) {
	rows, err := s.db.Query(`SELECT `+msgCols+` FROM deliveries d JOIN messages m ON m.id=d.message_id
		WHERE d.machine_id=? AND d.status IN (`+statuses+`) ORDER BY m.id LIMIT ?`, machineID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []protocol.Envelope
	for rows.Next() {
		e, err := scanEnv(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

func (s *Store) MarkSent(messageID, machineID string) {
	_, _ = s.db.Exec(`UPDATE deliveries SET status='sent', attempts=attempts+1, sent_at=? WHERE message_id=? AND machine_id=? AND status IN ('pending','sent')`, s.unix(), messageID, machineID)
}

// Ack records that the machine stored the message durably. Returns false if
// the machine never owed that message.
func (s *Store) Ack(messageID, machineID string) bool {
	r, err := s.db.Exec(`UPDATE deliveries SET status='acked', acked_at=? WHERE message_id=? AND machine_id=? AND status IN ('pending','sent')`, s.unix(), messageID, machineID)
	if err != nil {
		return false
	}
	n, _ := r.RowsAffected()
	return n > 0
}

type Stale struct {
	MachineID string
	Env       protocol.Envelope
}

// StaleSent lists deliveries sent before cutoff that are still unacked.
func (s *Store) StaleSent(cutoff int64, online []string) ([]Stale, error) {
	if len(online) == 0 {
		return nil, nil // nobody to redeliver to, and offline rows must not take the LIMIT slots
	}
	args := []any{cutoff}
	ph := make([]string, len(online))
	for i, id := range online {
		ph[i] = "?"
		args = append(args, id)
	}
	rows, err := s.db.Query(`SELECT d.machine_id,`+msgCols+` FROM deliveries d JOIN messages m ON m.id=d.message_id
		WHERE d.status='sent' AND d.sent_at<=? AND d.machine_id IN (`+strings.Join(ph, ",")+`) ORDER BY m.id LIMIT 200`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Stale
	for rows.Next() {
		var st Stale
		e, err := scanEnv(prefixRow{rows, &st.MachineID})
		if err != nil {
			return nil, err
		}
		st.Env = e
		out = append(out, st)
	}
	return out, rows.Err()
}

// prefixRow lets scanEnv read a row that starts with one extra column.
type prefixRow struct {
	r     *sql.Rows
	first *string
}

func (p prefixRow) Scan(dest ...any) error { return p.r.Scan(append([]any{p.first}, dest...)...) }

type ExpiredAsk struct {
	Env protocol.Envelope
}

// ExpireDue marks deliveries of expired messages as expired and returns the
// asks that timed out without an answer so the asker can be told.
func (s *Store) ExpireDue(now int64) ([]ExpiredAsk, error) {
	rows, err := s.db.Query(`SELECT `+msgCols+` FROM messages m WHERE m.type='ask' AND m.expires_at IS NOT NULL AND m.expires_at<=?
		AND NOT EXISTS (SELECT 1 FROM messages a WHERE a.reply_to=m.id AND a.type='answer')
		AND EXISTS (SELECT 1 FROM deliveries d WHERE d.message_id=m.id AND d.status!='expired')`, now)
	if err != nil {
		return nil, err
	}
	var asks []ExpiredAsk
	for rows.Next() {
		e, err := scanEnv(rows)
		if err != nil {
			rows.Close()
			return nil, err
		}
		asks = append(asks, ExpiredAsk{Env: e})
	}
	rows.Close()
	for _, a := range asks {
		if _, err := s.db.Exec(`UPDATE deliveries SET status='expired' WHERE message_id=?`, a.Env.ID); err != nil {
			return nil, err
		}
	}
	_, err = s.db.Exec(`UPDATE deliveries SET status='expired' WHERE status IN ('pending','sent') AND message_id IN
		(SELECT id FROM messages WHERE type!='ask' AND expires_at IS NOT NULL AND expires_at<=?)`, now)
	return asks, err
}

func (s *Store) AskCount(channelID, taskID, fromRole string) int {
	var n int
	_ = s.db.QueryRow(`SELECT COUNT(*) FROM messages WHERE channel_id=? AND task_id=? AND type='ask' AND from_role=?`, channelID, taskID, fromRole).Scan(&n)
	return n
}

// ReadyOverdue lists tasks that became ready before cutoff and were never started.
func (s *Store) ReadyOverdue(channelID string, cutoff int64) []string {
	rows, err := s.db.Query(`SELECT id FROM tasks WHERE channel_id=? AND status='ready' AND ready_at IS NOT NULL AND ready_at<=?`, channelID, cutoff)
	if err != nil {
		return nil
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var id string
		_ = rows.Scan(&id)
		out = append(out, id)
	}
	return out
}
