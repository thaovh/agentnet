package store

import (
	"database/sql"
	"path/filepath"
	"testing"
	"time"

	"agentnet/internal/protocol"
)

func open(t *testing.T) (*Store, *Channel) {
	t.Helper()
	st, err := Open(filepath.Join(t.TempDir(), "r.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	tok, err := st.CreateChannel("shop")
	if err != nil {
		t.Fatal(err)
	}
	ch, err := st.ChannelByAdminToken(tok)
	if err != nil {
		t.Fatal(err)
	}
	return st, ch
}

func TestSecretsAreStoredHashed(t *testing.T) {
	st, ch := open(t)
	code, _, _ := st.CreateInvite(ch.ID, "app", time.Hour)
	_, tok, err := st.RedeemInvite(code)
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{`SELECT admin_token_hash FROM channels`, `SELECT token_hash FROM machines`, `SELECT code_hash FROM invites`} {
		var h string
		if err := st.db.QueryRow(q).Scan(&h); err != nil {
			t.Fatal(err)
		}
		if h == tok || h == code || len(h) != 64 {
			t.Fatalf("%s holds %q", q, h)
		}
	}
}

func TestInviteExpiryReuseAndRoleSlot(t *testing.T) {
	st, ch := open(t)
	code, _, _ := st.CreateInvite(ch.ID, "app", time.Hour)
	m, _, err := st.RedeemInvite(code)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := st.RedeemInvite(code); err == nil {
		t.Fatal("single use")
	}
	if _, _, err := st.CreateInvite(ch.ID, "app", time.Hour); err == nil {
		t.Fatal("role slot is taken")
	}
	if err := st.Revoke(ch.ID, m.ID); err != nil {
		t.Fatal(err)
	}
	code2, _, err := st.CreateInvite(ch.ID, "app", time.Hour)
	if err != nil {
		t.Fatalf("revoking frees the role: %v", err)
	}
	if _, _, err := st.RedeemInvite(code2); err != nil {
		t.Fatal(err)
	}
	old := st.now
	st.now = func() time.Time { return old().Add(48 * time.Hour) }
	code3, _, _ := st.CreateInvite(ch.ID, "web", time.Hour)
	st.now = old
	st.now = func() time.Time { return old().Add(50 * time.Hour) }
	if _, _, err := st.RedeemInvite(code3); err == nil {
		t.Fatal("expired invite must fail")
	}
}

func TestRevokedTokenStopsWorking(t *testing.T) {
	st, ch := open(t)
	code, _, _ := st.CreateInvite(ch.ID, "app", time.Hour)
	m, tok, _ := st.RedeemInvite(code)
	if _, err := st.MachineByToken(tok); err != nil {
		t.Fatal(err)
	}
	_ = st.Revoke(ch.ID, m.ID)
	if _, err := st.MachineByToken(tok); err == nil {
		t.Fatal("revoked token must not authenticate")
	}
}

func TestMessageIDsAreOrderedAndExpiryRules(t *testing.T) {
	st, ch := open(t)
	code, _, _ := st.CreateInvite(ch.ID, "app", time.Hour)
	m, _, _ := st.RedeemInvite(code)
	var last string
	for i := 0; i < 50; i++ {
		e, err := st.AddMessage(NewMsg{Env: protocol.Envelope{Channel: ch.ID, From: "backend", To: []string{"app"}, Type: "notify", Body: "x"}, Recipients: []string{m.ID}})
		if err != nil {
			t.Fatal(err)
		}
		if e.ID <= last {
			t.Fatalf("ids must increase: %s after %s", e.ID, last)
		}
		last = e.ID
	}
	ask, _ := st.AddMessage(NewMsg{Env: protocol.Envelope{Channel: ch.ID, From: "backend", To: []string{"app"}, Type: "ask", Body: "q"}, Recipients: []string{m.ID}, ExpiresAt: time.Now().Add(-time.Second).Unix()})
	exp, err := st.ExpireDue(time.Now().Unix())
	if err != nil || len(exp) != 1 || exp[0].Env.ID != ask.ID {
		t.Fatalf("%v %v", exp, err)
	}
	if again, _ := st.ExpireDue(time.Now().Unix()); len(again) != 0 {
		t.Fatal("the asker must be told once")
	}
	// an answered ask never expires
	ask2, _ := st.AddMessage(NewMsg{Env: protocol.Envelope{Channel: ch.ID, From: "backend", To: []string{"app"}, Type: "ask", Body: "q2"}, Recipients: []string{m.ID}, ExpiresAt: time.Now().Add(-time.Second).Unix()})
	r := ask2.ID
	_, _ = st.AddMessage(NewMsg{Env: protocol.Envelope{Channel: ch.ID, From: "app", To: []string{"backend"}, Type: "answer", ReplyTo: &r, Body: "a"}})
	if exp, _ := st.ExpireDue(time.Now().Unix()); len(exp) != 0 {
		t.Fatalf("answered ask expired: %v", exp)
	}
}

func TestStaleSentSkipsOfflineMachines(t *testing.T) {
	st, _ := open(t)
	if got, _ := st.StaleSent(time.Now().Unix()+10, nil); len(got) != 0 {
		t.Fatal("no online machines means nothing to redeliver")
	}
}

func TestAdminResetKillsOutstandingInvites(t *testing.T) {
	st, ch := open(t)
	code, _, _ := st.CreateInvite(ch.ID, "app", time.Hour)
	if _, err := st.ResetAdminToken(ch.Name); err != nil {
		t.Fatal(err)
	}
	if _, _, err := st.RedeemInvite(code); err == nil {
		t.Fatal("an invite issued before the reset must not be redeemable")
	}
}

func TestAckCannotReviveExpiredDelivery(t *testing.T) {
	st, ch := open(t)
	code, _, _ := st.CreateInvite(ch.ID, "app", time.Hour)
	m, _, _ := st.RedeemInvite(code)
	ask, _ := st.AddMessage(NewMsg{Env: protocol.Envelope{Channel: ch.ID, From: "backend", To: []string{"app"}, Type: "ask", Body: "q"}, Recipients: []string{m.ID}, ExpiresAt: time.Now().Add(-time.Second).Unix()})
	if exp, _ := st.ExpireDue(time.Now().Unix()); len(exp) != 1 {
		t.Fatal("ask should expire")
	}
	if st.Ack(ask.ID, m.ID) {
		t.Fatal("ack of an expired delivery must be refused")
	}
	if again, _ := st.ExpireDue(time.Now().Unix()); len(again) != 0 {
		t.Fatal("expiry must not repeat after an ack")
	}
}

func TestStaleSentKeepsTopicAndApproval(t *testing.T) {
	st, ch := open(t)
	code, _, _ := st.CreateInvite(ch.ID, "app", time.Hour)
	m, _, _ := st.RedeemInvite(code)
	e, err := st.AddMessage(NewMsg{Env: protocol.Envelope{Channel: ch.ID, From: protocol.AdminRole, To: []string{"app"}, Type: protocol.TypeAdmin,
		Task: "tp1-app", Topic: "tp1", Approve: protocol.ApproveDeployProduction, Body: "ok"}, Recipients: []string{m.ID}})
	if err != nil {
		t.Fatal(err)
	}
	st.MarkSent(e.ID, m.ID)
	got, err := st.StaleSent(time.Now().Unix()+10, []string{m.ID})
	if err != nil || len(got) != 1 {
		t.Fatalf("%v %v", got, err)
	}
	if g := got[0].Env; g.Topic != "tp1" || g.Approve != protocol.ApproveDeployProduction || g.Task != "tp1-app" {
		t.Fatalf("a redelivered message lost its fields: %+v", g)
	}
}

func TestOldDatabaseGetsTheNewColumns(t *testing.T) {
	path := filepath.Join(t.TempDir(), "old.db")
	st, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	st.Close()
	// turn it back into a database made before topics existed
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{`DROP INDEX messages_topic`, `ALTER TABLE messages DROP COLUMN topic_id`, `ALTER TABLE messages DROP COLUMN approve`,
		`ALTER TABLE tasks DROP COLUMN topic_id`, `DROP TABLE topics`} {
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	db.Close()
	st, err = Open(path)
	if err != nil {
		t.Fatalf("an old database must be migrated, not refused: %v", err)
	}
	defer st.Close()
	ch, err := st.CreateChannel("shop")
	if err != nil {
		t.Fatal(err)
	}
	c, _ := st.ChannelByAdminToken(ch)
	if _, err := st.CreateTopic(c.ID, "t", "b"); err != nil {
		t.Fatal(err)
	}
}
