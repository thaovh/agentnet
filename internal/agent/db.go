// Package agent implements agentd: the per-machine daemon.
package agent

import (
	"database/sql"
	"encoding/json"
	"errors"
	"path/filepath"
	"time"

	_ "modernc.org/sqlite"

	"agentnet/internal/protocol"
)

const localSchema = `
CREATE TABLE IF NOT EXISTS inbox (
  message_id TEXT NOT NULL,
  session TEXT NOT NULL,
  envelope_json TEXT NOT NULL,
  state TEXT NOT NULL,            -- queued | running | handled | failed
  attempts INTEGER NOT NULL DEFAULT 0,
  received_at INTEGER NOT NULL,
  PRIMARY KEY (message_id, session)
);
CREATE INDEX IF NOT EXISTS inbox_q ON inbox (session, state, message_id);
CREATE TABLE IF NOT EXISTS outbox (
  client_msg_id TEXT PRIMARY KEY,
  frame_json TEXT NOT NULL,
  created_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS sessions (name TEXT PRIMARY KEY, session_id TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS wakes (ts INTEGER NOT NULL);
`

func openLocal(home string) (*sql.DB, error) {
	db, err := sql.Open("sqlite", filepath.Join(home, "agentd.db")+"?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=synchronous(FULL)")
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	if _, err := db.Exec(localSchema); err != nil {
		db.Close()
		return nil, err
	}
	// A crash mid-run leaves rows 'running'; they were never handled.
	_, _ = db.Exec(`UPDATE inbox SET state='queued' WHERE state='running'`)
	return db, nil
}

type queued struct {
	Env protocol.Envelope
}

// maxQueued bounds the unhandled rows. Past it we stop acking, so the relay keeps
// the message (and expires it by its own TTL) instead of this disk filling up.
const maxQueued = 2000

var errInboxFull = errors.New("local inbox is full")

// storeIncoming persists env for a session; false means it was already stored.
func (d *Daemon) storeIncoming(env protocol.Envelope, session string) (bool, error) {
	var n int
	if err := d.db.QueryRow(`SELECT COUNT(*) FROM inbox WHERE message_id=? AND session=?`, env.ID, session).Scan(&n); err != nil {
		return false, err
	}
	if n > 0 {
		return false, nil
	}
	var q int
	_ = d.db.QueryRow(`SELECT COUNT(*) FROM inbox WHERE state IN ('queued','running')`).Scan(&q)
	if q >= maxQueued {
		return false, errInboxFull
	}
	b, _ := json.Marshal(env)
	_, err := d.db.Exec(`INSERT OR IGNORE INTO inbox(message_id,session,envelope_json,state,received_at) VALUES(?,?,?,'queued',?)`,
		env.ID, session, string(b), time.Now().Unix())
	return err == nil, err
}

func (d *Daemon) takeQueued(session string, limit int) ([]protocol.Envelope, error) {
	rows, err := d.db.Query(`SELECT envelope_json FROM inbox WHERE session=? AND state='queued' ORDER BY message_id LIMIT ?`, session, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []protocol.Envelope
	for rows.Next() {
		var s string
		var e protocol.Envelope
		if err := rows.Scan(&s); err != nil {
			return nil, err
		}
		if json.Unmarshal([]byte(s), &e) == nil {
			out = append(out, e)
		}
	}
	return out, rows.Err()
}

func (d *Daemon) setState(session string, ids []string, state string, bumpAttempts bool) {
	for _, id := range ids {
		if bumpAttempts {
			_, _ = d.db.Exec(`UPDATE inbox SET state=?, attempts=attempts+1 WHERE message_id=? AND session=?`, state, id, session)
		} else {
			_, _ = d.db.Exec(`UPDATE inbox SET state=? WHERE message_id=? AND session=?`, state, id, session)
		}
	}
}

func (d *Daemon) attempts(session, id string) int {
	var n int
	_ = d.db.QueryRow(`SELECT attempts FROM inbox WHERE message_id=? AND session=?`, id, session).Scan(&n)
	return n
}

func (d *Daemon) queueLen() map[string]int {
	out := map[string]int{}
	rows, err := d.db.Query(`SELECT session, COUNT(*) FROM inbox WHERE state IN ('queued','running') GROUP BY session`)
	if err != nil {
		return out
	}
	defer rows.Close()
	for rows.Next() {
		var s string
		var n int
		_ = rows.Scan(&s, &n)
		out[s] = n
	}
	return out
}

func (d *Daemon) sessionID(name string) string {
	var s string
	_ = d.db.QueryRow(`SELECT session_id FROM sessions WHERE name=?`, name).Scan(&s)
	return s
}

func (d *Daemon) saveSessionID(name, id string) {
	_, _ = d.db.Exec(`INSERT INTO sessions(name,session_id) VALUES(?,?) ON CONFLICT(name) DO UPDATE SET session_id=excluded.session_id`, name, id)
}

func (d *Daemon) clearSessionID(name string) {
	_, _ = d.db.Exec(`DELETE FROM sessions WHERE name=?`, name)
}

func (d *Daemon) wakesLastHour() int {
	var n int
	_ = d.db.QueryRow(`SELECT COUNT(*) FROM wakes WHERE ts>?`, time.Now().Add(-time.Hour).Unix()).Scan(&n)
	return n
}

func (d *Daemon) recordWake() {
	now := time.Now().Unix()
	_, _ = d.db.Exec(`INSERT INTO wakes(ts) VALUES(?)`, now)
	_, _ = d.db.Exec(`DELETE FROM wakes WHERE ts<?`, now-7200)
}
