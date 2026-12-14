// Package store is the relay's SQLite persistence layer.
package store

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"time"

	"github.com/oklog/ulid/v2"
	_ "modernc.org/sqlite"

	"agentnet/internal/auth"
	"agentnet/internal/protocol"
)

var (
	ErrNotFound = errors.New("not found")
	ErrConflict = errors.New("conflict")
	ErrInvalid  = errors.New("invalid")
)

const schema = `
CREATE TABLE IF NOT EXISTS channels (
  id TEXT PRIMARY KEY,
  name TEXT NOT NULL UNIQUE,
  admin_token_hash TEXT NOT NULL,
  created_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS machines (
  id TEXT PRIMARY KEY,
  channel_id TEXT NOT NULL REFERENCES channels(id),
  role TEXT NOT NULL,
  token_hash TEXT NOT NULL UNIQUE,
  sessions_json TEXT NOT NULL DEFAULT '[]',
  last_seen_at INTEGER,
  revoked_at INTEGER
);
CREATE UNIQUE INDEX IF NOT EXISTS machines_active_role ON machines (channel_id, role) WHERE revoked_at IS NULL;
CREATE TABLE IF NOT EXISTS invites (
  code_hash TEXT PRIMARY KEY,
  channel_id TEXT NOT NULL REFERENCES channels(id),
  role TEXT NOT NULL,
  expires_at INTEGER NOT NULL,
  used_at INTEGER
);
CREATE TABLE IF NOT EXISTS messages (
  id TEXT PRIMARY KEY,
  channel_id TEXT NOT NULL REFERENCES channels(id),
  from_role TEXT NOT NULL,
  to_json TEXT NOT NULL,
  type TEXT NOT NULL,
  reply_to TEXT,
  task_id TEXT,
  hops INTEGER NOT NULL DEFAULT 0,
  body TEXT NOT NULL,
  ref_json TEXT,
  expires_at INTEGER,
  created_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS messages_reply ON messages (reply_to);
CREATE INDEX IF NOT EXISTS messages_task ON messages (channel_id, task_id, type);
CREATE TABLE IF NOT EXISTS deliveries (
  message_id TEXT NOT NULL REFERENCES messages(id),
  machine_id TEXT NOT NULL REFERENCES machines(id),
  status TEXT NOT NULL,
  attempts INTEGER NOT NULL DEFAULT 0,
  sent_at INTEGER,
  acked_at INTEGER,
  PRIMARY KEY (message_id, machine_id)
);
CREATE INDEX IF NOT EXISTS deliveries_open ON deliveries (machine_id, status, message_id);
CREATE TABLE IF NOT EXISTS client_msgs (
  machine_id TEXT NOT NULL,
  client_msg_id TEXT NOT NULL,
  message_id TEXT NOT NULL,
  PRIMARY KEY (machine_id, client_msg_id)
);
CREATE TABLE IF NOT EXISTS tasks (
  id TEXT NOT NULL,
  channel_id TEXT NOT NULL REFERENCES channels(id),
  title TEXT NOT NULL,
  owner_role TEXT NOT NULL,
  priority INTEGER NOT NULL DEFAULT 0,
  status TEXT NOT NULL,
  ref_json TEXT,
  note TEXT,
  ready_at INTEGER,
  updated_at INTEGER NOT NULL,
  PRIMARY KEY (channel_id, id)
);
CREATE TABLE IF NOT EXISTS task_deps (
  channel_id TEXT NOT NULL,
  task_id TEXT NOT NULL,
  depends_on TEXT NOT NULL,
  PRIMARY KEY (channel_id, task_id, depends_on)
);
CREATE TABLE IF NOT EXISTS topics (
  id TEXT NOT NULL,
  channel_id TEXT NOT NULL REFERENCES channels(id),
  title TEXT NOT NULL,
  body TEXT NOT NULL,
  status TEXT NOT NULL DEFAULT 'open',
  created_at INTEGER NOT NULL,
  PRIMARY KEY (channel_id, id)
);
CREATE TABLE IF NOT EXISTS audit (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  channel_id TEXT NOT NULL,
  actor TEXT NOT NULL,
  action TEXT NOT NULL,
  detail_json TEXT,
  created_at INTEGER NOT NULL
);
`

type Store struct {
	db  *sql.DB
	mu  sync.Mutex // guards ulid entropy
	ent *ulid.MonotonicEntropy
	now func() time.Time
}

func Open(path string) (*Store, error) {
	dsn := path + "?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=foreign_keys(1)&_pragma=synchronous(NORMAL)"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1) // one writer; keeps ordering and avoids SQLITE_BUSY
	if _, err := db.Exec(schema); err != nil {
		db.Close()
		return nil, fmt.Errorf("schema: %w", err)
	}
	if err := migrate(db); err != nil {
		db.Close()
		return nil, fmt.Errorf("migrate: %w", err)
	}
	return &Store{db: db, ent: ulid.Monotonic(rand.New(rand.NewSource(time.Now().UnixNano())), 0), now: time.Now}, nil
}

// migrate adds columns that older databases lack.
func migrate(db *sql.DB) error {
	add := func(table, col, def string) error {
		rows, err := db.Query(`SELECT name FROM pragma_table_info(?)`, table)
		if err != nil {
			return err
		}
		have := false
		for rows.Next() {
			var n string
			_ = rows.Scan(&n)
			if n == col {
				have = true
			}
		}
		rows.Close()
		if have {
			return nil
		}
		_, err = db.Exec(`ALTER TABLE ` + table + ` ADD COLUMN ` + col + ` ` + def)
		return err
	}
	for _, c := range [][3]string{{"messages", "topic_id", "TEXT"}, {"messages", "approve", "TEXT"}, {"tasks", "topic_id", "TEXT"}} {
		if err := add(c[0], c[1], c[2]); err != nil {
			return err
		}
	}
	_, err := db.Exec(`CREATE INDEX IF NOT EXISTS messages_topic ON messages (channel_id, topic_id)`)
	return err
}

func (s *Store) Close() error { return s.db.Close() }

func (s *Store) newID() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return ulid.MustNew(ulid.Timestamp(s.now()), s.ent).String()
}

func (s *Store) unix() int64 { return s.now().Unix() }

// ---- channels, machines, invites ----

type Channel struct {
	ID, Name  string
	AdminHash string // lets web sessions notice that the admin token was reset
}

func (s *Store) CreateChannel(name string) (adminToken string, err error) {
	if !protocol.ValidTaskID(name) {
		return "", fmt.Errorf("%w: bad channel name", ErrInvalid)
	}
	adminToken = auth.NewAdminToken()
	_, err = s.db.Exec(`INSERT INTO channels(id,name,admin_token_hash,created_at) VALUES(?,?,?,?)`,
		s.newID(), name, auth.Hash(adminToken), s.unix())
	if err != nil {
		return "", fmt.Errorf("%w: channel exists?", ErrConflict)
	}
	return adminToken, nil
}

func (s *Store) ChannelByAdminToken(token string) (*Channel, error) {
	var c Channel
	err := s.db.QueryRow(`SELECT id,name,admin_token_hash FROM channels WHERE admin_token_hash=?`, auth.Hash(token)).Scan(&c.ID, &c.Name, &c.AdminHash)
	if err != nil {
		return nil, ErrNotFound
	}
	return &c, nil
}

func (s *Store) ChannelByID(id string) (*Channel, error) {
	var c Channel
	if err := s.db.QueryRow(`SELECT id,name,admin_token_hash FROM channels WHERE id=?`, id).Scan(&c.ID, &c.Name, &c.AdminHash); err != nil {
		return nil, ErrNotFound
	}
	return &c, nil
}

func (s *Store) ResetAdminToken(name string) (string, error) {
	tok := auth.NewAdminToken()
	tx, err := s.db.Begin()
	if err != nil {
		return "", err
	}
	defer tx.Rollback()
	r, err := tx.Exec(`UPDATE channels SET admin_token_hash=? WHERE name=?`, auth.Hash(tok), name)
	if err != nil {
		return "", err
	}
	if n, _ := r.RowsAffected(); n == 0 {
		return "", ErrNotFound
	}
	// Invites issued under the old token must not outlive it.
	if _, err := tx.Exec(`UPDATE invites SET used_at=? WHERE used_at IS NULL AND channel_id=(SELECT id FROM channels WHERE name=?)`, s.unix(), name); err != nil {
		return "", err
	}
	if err := tx.Commit(); err != nil {
		return "", err
	}
	return tok, nil
}

type Machine struct {
	ID          string
	ChannelID   string
	ChannelName string
	Role        string
	Sessions    []protocol.Session
	LastSeen    int64
	Revoked     bool
}

func (s *Store) CreateInvite(channelID, role string, ttl time.Duration) (code string, expires int64, err error) {
	if !protocol.ValidRole(role) {
		return "", 0, fmt.Errorf("%w: bad role", ErrInvalid)
	}
	var n int
	_ = s.db.QueryRow(`SELECT COUNT(*) FROM machines WHERE channel_id=? AND role=? AND revoked_at IS NULL`, channelID, role).Scan(&n)
	if n > 0 {
		return "", 0, fmt.Errorf("%w: role %q already has a machine; revoke it first", ErrConflict, role)
	}
	code = auth.NewInviteCode()
	expires = s.now().Add(ttl).Unix()
	_, err = s.db.Exec(`INSERT INTO invites(code_hash,channel_id,role,expires_at) VALUES(?,?,?,?)`, auth.Hash(code), channelID, role, expires)
	return code, expires, err
}

// RedeemInvite consumes a one-time invite and creates the machine.
func (s *Store) RedeemInvite(code string) (*Machine, string, error) {
	tx, err := s.db.Begin()
	if err != nil {
		return nil, "", err
	}
	defer tx.Rollback()
	var chID, role string
	var exp int64
	var used sql.NullInt64
	err = tx.QueryRow(`SELECT channel_id,role,expires_at,used_at FROM invites WHERE code_hash=?`, auth.Hash(code)).Scan(&chID, &role, &exp, &used)
	if err != nil || used.Valid || exp < s.unix() {
		return nil, "", ErrNotFound
	}
	var chName string
	if err := tx.QueryRow(`SELECT name FROM channels WHERE id=?`, chID).Scan(&chName); err != nil {
		return nil, "", ErrNotFound
	}
	token := auth.NewMachineToken()
	m := &Machine{ID: auth.NewMachineID(), ChannelID: chID, ChannelName: chName, Role: role}
	if _, err := tx.Exec(`INSERT INTO machines(id,channel_id,role,token_hash) VALUES(?,?,?,?)`, m.ID, chID, role, auth.Hash(token)); err != nil {
		return nil, "", fmt.Errorf("%w: role already taken", ErrConflict)
	}
	if _, err := tx.Exec(`UPDATE invites SET used_at=? WHERE code_hash=?`, s.unix(), auth.Hash(code)); err != nil {
		return nil, "", err
	}
	return m, token, tx.Commit()
}

func scanMachine(row interface{ Scan(...any) error }) (*Machine, error) {
	var m Machine
	var sj string
	var ls, rv sql.NullInt64
	if err := row.Scan(&m.ID, &m.ChannelID, &m.ChannelName, &m.Role, &sj, &ls, &rv); err != nil {
		return nil, err
	}
	_ = json.Unmarshal([]byte(sj), &m.Sessions)
	m.LastSeen, m.Revoked = ls.Int64, rv.Valid
	return &m, nil
}

const machineCols = `m.id,m.channel_id,c.name,m.role,m.sessions_json,m.last_seen_at,m.revoked_at`

func (s *Store) MachineByToken(token string) (*Machine, error) {
	m, err := scanMachine(s.db.QueryRow(`SELECT `+machineCols+` FROM machines m JOIN channels c ON c.id=m.channel_id WHERE m.token_hash=?`, auth.Hash(token)))
	if err != nil || m.Revoked {
		return nil, ErrNotFound
	}
	return m, nil
}

func (s *Store) MachineByID(id string) (*Machine, error) {
	m, err := scanMachine(s.db.QueryRow(`SELECT `+machineCols+` FROM machines m JOIN channels c ON c.id=m.channel_id WHERE m.id=?`, id))
	if err != nil {
		return nil, ErrNotFound
	}
	return m, nil
}

func (s *Store) ListMachines(channelID string) ([]*Machine, error) {
	rows, err := s.db.Query(`SELECT `+machineCols+` FROM machines m JOIN channels c ON c.id=m.channel_id WHERE m.channel_id=? AND m.revoked_at IS NULL ORDER BY m.role`, channelID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*Machine
	for rows.Next() {
		m, err := scanMachine(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, m)
	}
	return out, rows.Err()
}

func (s *Store) MachinesByRole(channelID, role string) ([]*Machine, error) {
	all, err := s.ListMachines(channelID)
	if err != nil {
		return nil, err
	}
	var out []*Machine
	for _, m := range all {
		if m.Role == role {
			out = append(out, m)
		}
	}
	return out, nil
}

func (s *Store) Revoke(channelID, machineID string) error {
	r, err := s.db.Exec(`UPDATE machines SET revoked_at=? WHERE id=? AND channel_id=? AND revoked_at IS NULL`, s.unix(), machineID, channelID)
	if err != nil {
		return err
	}
	if n, _ := r.RowsAffected(); n == 0 {
		return ErrNotFound
	}
	_, err = s.db.Exec(`UPDATE deliveries SET status='expired' WHERE machine_id=? AND status IN ('pending','sent')`, machineID)
	return err
}

func (s *Store) SetSessions(machineID string, sess []protocol.Session) error {
	b, _ := json.Marshal(sess)
	_, err := s.db.Exec(`UPDATE machines SET sessions_json=? WHERE id=?`, string(b), machineID)
	return err
}

func (s *Store) Touch(machineID string) {
	_, _ = s.db.Exec(`UPDATE machines SET last_seen_at=? WHERE id=?`, s.unix(), machineID)
}

// ---- audit ----

type AuditRow struct {
	ID        int64           `json:"id"`
	Actor     string          `json:"actor"`
	Action    string          `json:"action"`
	Detail    json.RawMessage `json:"detail,omitempty"`
	CreatedAt int64           `json:"created_at"`
}

func (s *Store) Audit(channelID, actor, action string, detail any) {
	b, _ := json.Marshal(detail)
	_, _ = s.db.Exec(`INSERT INTO audit(channel_id,actor,action,detail_json,created_at) VALUES(?,?,?,?,?)`, channelID, actor, action, string(b), s.unix())
}

func (s *Store) ListAudit(channelID string, limit int) ([]AuditRow, error) {
	rows, err := s.db.Query(`SELECT id,actor,action,COALESCE(detail_json,'null'),created_at FROM audit WHERE channel_id=? ORDER BY id DESC LIMIT ?`, channelID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []AuditRow
	for rows.Next() {
		var a AuditRow
		var d string
		if err := rows.Scan(&a.ID, &a.Actor, &a.Action, &d, &a.CreatedAt); err != nil {
			return nil, err
		}
		a.Detail = json.RawMessage(d)
		out = append(out, a)
	}
	return out, rows.Err()
}

// DB exposes the handle for tests.
func (s *Store) DB() *sql.DB { return s.db }
