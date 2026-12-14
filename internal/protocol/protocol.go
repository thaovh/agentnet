// Package protocol defines the wire types shared by relay, agentd, bridge and relayctl.
// docs/protocol.md is the human readable source of truth.
package protocol

import (
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"unicode/utf8"
)

const (
	Subprotocol = "agentnet.v1"
	MaxBody     = 16 * 1024
	RelayRole   = "relay"
	AdminRole   = "admin" // the human admin; never a machine role
	DefaultSess = "inbox"
)

// Message types.
const (
	TypeNotify     = "notify"
	TypeAsk        = "ask"
	TypeAnswer     = "answer"
	TypeTaskUpdate = "task_update"
	TypeTaskReady  = "task_ready"
	TypeAdmin      = "admin"     // a reply or instruction from the admin, written on the dashboard
	TypeTopicAsk   = "topic_ask" // a role asking the admin; stored for the dashboard, delivered to no machine
	TypeTopicPost  = "topic_post"
)

// Task statuses.
const (
	StatusBlocked    = "blocked"
	StatusReady      = "ready"
	StatusInProgress = "in_progress"
	StatusDone       = "done"
	StatusFailed     = "failed"
	StatusWaiting    = "waiting" // waiting for the admin to answer a topic question
)

// WebSocket close codes.
const (
	CloseUnauthorized = 4401
	CloseReplaced     = 4409
	CloseBadVersion   = 4426
)

// Error codes carried by "error" frames.
const (
	ErrInvalid       = "invalid"
	ErrUnknownRole   = "unknown_role"
	ErrHopsExceeded  = "hops_exceeded"
	ErrAskLimit      = "ask_limit"
	ErrRateLimited   = "rate_limited"
	ErrTaskNotOwned  = "task_not_owned"
	ErrBadTransition = "bad_transition"
	ErrSecret        = "secret_detected"
	ErrNotFound      = "not_found"
)

type Ref struct {
	Commit  string `json:"commit,omitempty"`
	Openapi string `json:"openapi,omitempty"`
	URL     string `json:"url,omitempty"`
}

func (r *Ref) Empty() bool { return r == nil || (r.Commit == "" && r.Openapi == "" && r.URL == "") }

type Envelope struct {
	ID      string   `json:"id"`
	Channel string   `json:"channel"`
	From    string   `json:"from"`
	To      []string `json:"to"`
	Type    string   `json:"type"`
	ReplyTo *string  `json:"reply_to"`
	Task    string   `json:"task,omitempty"`
	Hops    int      `json:"hops"`
	Body    string   `json:"body"`
	Ref     *Ref     `json:"ref,omitempty"`
	Sent    int64    `json:"sent,omitempty"` // unix seconds, set by relay
	Topic   string   `json:"topic,omitempty"`
	// Approve is set only by the relay, from the admin API. It grants the receiving
	// agentd one extra permission for the run that handles this message.
	Approve string `json:"approve,omitempty"`
}

type Session struct {
	Name      string `json:"name"`
	SessionID string `json:"session_id,omitempty"`
	Status    string `json:"status,omitempty"`
}

type Peer struct {
	Role     string   `json:"role"`
	Online   bool     `json:"online"`
	Sessions []string `json:"sessions"` // names only, never session IDs
}

type Task struct {
	ID        string   `json:"id"`
	Title     string   `json:"title"`
	OwnerRole string   `json:"owner_role"`
	Priority  int      `json:"priority"`
	Status    string   `json:"status"`
	DependsOn []string `json:"depends_on"`
	Ref       *Ref     `json:"ref,omitempty"`
	Note      string   `json:"note,omitempty"`
	UpdatedAt int64    `json:"updated_at,omitempty"`
	Topic     string   `json:"topic,omitempty"`
}

// ApproveDeployProduction is the one grant an admin reply can carry.
const ApproveDeployProduction = "deploy_production"

type ThreadMsg struct {
	From string `json:"from"`
	Type string `json:"type"`
	Task string `json:"task,omitempty"`
	Body string `json:"body"`
	At   int64  `json:"at"`
}

// Topic is an admin-written brief shared with the roles it tags.
type Topic struct {
	ID        string      `json:"id"`
	Title     string      `json:"title"`
	Body      string      `json:"body"`
	Status    string      `json:"status"` // open, done, closed
	CreatedAt int64       `json:"created_at"`
	Tasks     []Task      `json:"tasks,omitempty"`
	Thread    []ThreadMsg `json:"thread,omitempty"`
}

// Frame is the single JSON object used on the WebSocket. Only the fields that
// belong to a given Type are filled in; see docs/protocol.md.
type Frame struct {
	Type         string    `json:"type"`
	ReqID        string    `json:"req_id,omitempty"`
	MachineID    string    `json:"machine_id,omitempty"`
	Role         string    `json:"role,omitempty"`
	Channel      string    `json:"channel,omitempty"`
	HeartbeatSec int       `json:"heartbeat_sec,omitempty"`
	Sessions     []Session `json:"sessions,omitempty"`
	PendingCount int       `json:"pending_count,omitempty"`
	ClientMsgID  string    `json:"client_msg_id,omitempty"`
	To           []string  `json:"to,omitempty"`
	MsgType      string    `json:"msg_type,omitempty"`
	Body         string    `json:"body,omitempty"`
	Ref          *Ref      `json:"ref,omitempty"`
	ReplyTo      string    `json:"reply_to,omitempty"`
	Task         string    `json:"task,omitempty"`
	TimeoutSec   int       `json:"timeout_sec,omitempty"`
	Hops         int       `json:"hops,omitempty"` // hops of the message that triggered this send
	MessageID    string    `json:"message_id,omitempty"`
	Envelope     *Envelope `json:"envelope,omitempty"`
	Peers        []Peer    `json:"peers,omitempty"`
	Tasks        []Task    `json:"tasks,omitempty"`
	TaskID       string    `json:"id,omitempty"`
	Status       string    `json:"status,omitempty"`
	Note         string    `json:"note,omitempty"`
	Changed      *Task     `json:"changed_task,omitempty"` // task_changed / task_update_result
	Code         string    `json:"code,omitempty"`
	Message      string    `json:"message,omitempty"`
	Topic        string    `json:"topic,omitempty"`
	TopicInfo    *Topic    `json:"topic_info,omitempty"`
}

func (f Frame) Marshal() []byte { b, _ := json.Marshal(f); return b }

var (
	roleRe = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,31}$`)
	sessRe = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,31}$`)
	taskRe = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$`)
)

func ValidRole(s string) bool   { return roleRe.MatchString(s) && s != RelayRole && s != AdminRole }
func ValidTaskID(s string) bool { return taskRe.MatchString(s) }

// ParseAddress splits "backend" or "backend/orders" into role and session.
// A bare role maps to the default session "inbox".
func ParseAddress(a string) (role, session string, err error) {
	if a == "*" {
		return "*", "", nil
	}
	role, session, found := strings.Cut(a, "/")
	if !ValidRole(role) {
		return "", "", fmt.Errorf("invalid role in address %q", a)
	}
	if !found || session == "" {
		return role, DefaultSess, nil
	}
	if !sessRe.MatchString(session) {
		return "", "", fmt.Errorf("invalid session in address %q", a)
	}
	return role, session, nil
}

// ValidateSend checks the fields a machine supplies when sending a message.
func ValidateSend(msgType string, to []string, body string) error {
	switch msgType {
	case TypeNotify, TypeAsk, TypeAnswer:
	default:
		return fmt.Errorf("msg_type %q not allowed", msgType)
	}
	if len(body) == 0 {
		return errors.New("body is empty")
	}
	if len(body) > MaxBody {
		return fmt.Errorf("body exceeds %d bytes", MaxBody)
	}
	if len(to) == 0 && msgType != TypeAnswer {
		return errors.New("to is empty")
	}
	for _, a := range to {
		if _, _, err := ParseAddress(a); err != nil {
			return err
		}
	}
	if msgType == TypeAsk && (len(to) != 1 || to[0] == "*") {
		return errors.New("ask needs exactly one role")
	}
	return nil
}

var secretRes = []*regexp.Regexp{
	regexp.MustCompile(`sk-ant-[A-Za-z0-9_-]{16,}`),
	regexp.MustCompile(`sk-[A-Za-z0-9]{32,}`),
	regexp.MustCompile(`AKIA[0-9A-Z]{16}`),
	regexp.MustCompile(`gh[pousr]_[A-Za-z0-9]{30,}`),
	regexp.MustCompile(`xox[baprs]-[A-Za-z0-9-]{10,}`),
	regexp.MustCompile(`-----BEGIN [A-Z ]*PRIVATE KEY-----`),
	regexp.MustCompile(`(?im)^\s*(export\s+)?[A-Z][A-Z0-9_]*(API_?KEY|SECRET|TOKEN|PASSWORD|PASSWD)[A-Z0-9_]*\s*=\s*\S{6,}`),
	regexp.MustCompile(`(?i)\b(api[_-]?key|secret|token|password)["']?\s*[:=]\s*["']?[A-Za-z0-9_\-./+]{16,}`),
}

// FindSecret reports whether s looks like it contains a credential.
func FindSecret(s string) (bool, string) {
	for _, re := range secretRes {
		if re.MatchString(s) {
			return true, re.String()
		}
	}
	return false, ""
}

// ScrubEnvelope returns a copy that is safe to forward to another machine.
func (e Envelope) Scrub() Envelope { return e } // Envelope has no session-id field by construction.

// TruncateUTF8 cuts s to at most n bytes without splitting a character.
func TruncateUTF8(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}

const maxRefField = 512

// CheckRef bounds and scans the free-text fields of a ref, which travel to other
// machines and into their prompts just like the body does.
func CheckRef(r *Ref) error {
	if r == nil {
		return nil
	}
	for name, v := range map[string]string{"commit": r.Commit, "openapi": r.Openapi, "url": r.URL} {
		if len(v) > maxRefField {
			return fmt.Errorf("ref.%s longer than %d bytes", name, maxRefField)
		}
		if bad, _ := FindSecret(v); bad {
			return fmt.Errorf("ref.%s looks like it contains a secret", name)
		}
	}
	return nil
}
