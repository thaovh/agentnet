package hub

import (
	"testing"

	"agentnet/internal/config"
)

func defaultCfg() config.Relay { return config.DefaultRelay() }

func TestAuditConnIsCoalesced(t *testing.T) {
	h := &Hub{}
	if !h.auditConn("m1") {
		t.Fatal("first connect is audited")
	}
	if h.auditConn("m1") {
		t.Fatal("a reconnect within a minute is not audited again")
	}
	if !h.auditConn("m2") {
		t.Fatal("another machine is audited")
	}
}
