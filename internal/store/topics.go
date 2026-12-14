package store

import (
	"fmt"
	"strings"

	"agentnet/internal/protocol"
)

const (
	TopicOpen   = "open"
	TopicDone   = "done"
	TopicClosed = "closed"

	MaxTopicTitle = 200
	threadLimit   = 200
)

// CreateTopic stores a new topic; the caller creates its tasks.
func (s *Store) CreateTopic(channelID, title, body string) (*protocol.Topic, error) {
	title = strings.TrimSpace(title)
	if title == "" || len(title) > MaxTopicTitle || len(body) > protocol.MaxBody {
		return nil, fmt.Errorf("%w: title (1-%d bytes) and body (up to %d bytes) are required", ErrInvalid, MaxTopicTitle, protocol.MaxBody)
	}
	id := "tp" + strings.ToLower(s.newID()[18:])
	now := s.unix()
	if _, err := s.db.Exec(`INSERT INTO topics(id,channel_id,title,body,status,created_at) VALUES(?,?,?,?,?,?)`, id, channelID, title, body, TopicOpen, now); err != nil {
		return nil, err
	}
	return &protocol.Topic{ID: id, Title: title, Body: body, Status: TopicOpen, CreatedAt: now}, nil
}

func (s *Store) topicTasks(channelID, topicID string) ([]protocol.Task, error) {
	all, err := s.ListTasks(channelID)
	if err != nil {
		return nil, err
	}
	var out []protocol.Task
	for _, t := range all {
		if t.Topic == topicID {
			out = append(out, t)
		}
	}
	return out, nil
}

func (s *Store) TopicTasks(channelID, topicID string) ([]protocol.Task, error) {
	return s.topicTasks(channelID, topicID)
}

// GetTopic returns the topic with its tasks and, when thread is true, the conversation.
func (s *Store) GetTopic(channelID, id string, thread bool) (*protocol.Topic, error) {
	var t protocol.Topic
	if err := s.db.QueryRow(`SELECT id,title,body,status,created_at FROM topics WHERE channel_id=? AND id=?`, channelID, id).
		Scan(&t.ID, &t.Title, &t.Body, &t.Status, &t.CreatedAt); err != nil {
		return nil, ErrNotFound
	}
	var err error
	if t.Tasks, err = s.topicTasks(channelID, id); err != nil {
		return nil, err
	}
	if thread {
		rows, err := s.db.Query(`SELECT * FROM (SELECT from_role,type,task_id,body,created_at,id FROM messages WHERE channel_id=? AND topic_id=? AND type IN (?,?,?) ORDER BY id DESC LIMIT ?) ORDER BY id`,
			channelID, id, protocol.TypeAdmin, protocol.TypeTopicAsk, protocol.TypeTopicPost, threadLimit)
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		for rows.Next() {
			var m protocol.ThreadMsg
			var task, mid *string
			if err := rows.Scan(&m.From, &m.Type, &task, &m.Body, &m.At, &mid); err != nil {
				return nil, err
			}
			if task != nil {
				m.Task = *task
			}
			t.Thread = append(t.Thread, m)
		}
	}
	return &t, nil
}

func (s *Store) ListTopics(channelID string) ([]protocol.Topic, error) {
	rows, err := s.db.Query(`SELECT id FROM topics WHERE channel_id=? ORDER BY created_at DESC, id DESC LIMIT 200`, channelID)
	if err != nil {
		return nil, err
	}
	var ids []string
	for rows.Next() {
		var id string
		_ = rows.Scan(&id)
		ids = append(ids, id)
	}
	rows.Close()
	out := make([]protocol.Topic, 0, len(ids))
	for _, id := range ids {
		t, err := s.GetTopic(channelID, id, false)
		if err == nil {
			out = append(out, *t)
		}
	}
	return out, nil
}

func (s *Store) SetTopicStatus(channelID, id, status string) error {
	r, err := s.db.Exec(`UPDATE topics SET status=? WHERE channel_id=? AND id=?`, status, channelID, id)
	if err != nil {
		return err
	}
	if n, _ := r.RowsAffected(); n == 0 {
		return ErrNotFound
	}
	return nil
}

// CountTopicAsks counts the questions a task has put to the admin.
func (s *Store) CountTopicAsks(channelID, taskID string) int {
	var n int
	_ = s.db.QueryRow(`SELECT COUNT(*) FROM messages WHERE channel_id=? AND task_id=? AND type=?`, channelID, taskID, protocol.TypeTopicAsk).Scan(&n)
	return n
}
