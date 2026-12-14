package store

// TaskReadyUndelivered returns ready tasks owned by role for which no task_ready
// message was ever delivered to this machine (e.g. it joined after the task unlocked).
func (s *Store) TaskReadyUndelivered(channelID, machineID, role string) []string {
	rows, err := s.db.Query(`SELECT t.id FROM tasks t WHERE t.channel_id=? AND t.owner_role=? AND t.status='ready'
		AND NOT EXISTS (SELECT 1 FROM deliveries d JOIN messages m ON m.id=d.message_id
			WHERE d.machine_id=? AND m.type='task_ready' AND m.task_id=t.id AND m.created_at>=COALESCE(t.ready_at,0)
			AND d.status!='expired')
		ORDER BY t.priority DESC, t.id`, channelID, role, machineID)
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
