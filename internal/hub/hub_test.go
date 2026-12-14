package hub

import (
	"testing"
	"time"
)

func TestSubscribersOnlyHearTheirOwnChannel(t *testing.T) {
	h := New(nil, defaultCfg())
	a, ua := h.Subscribe("chan-a")
	b, ub := h.Subscribe("chan-b")
	defer ua()
	defer ub()
	h.poke("chan-a")
	select {
	case <-a:
	case <-time.After(time.Second):
		t.Fatal("chan-a subscriber must be poked")
	}
	select {
	case <-b:
		t.Fatal("chan-b subscriber must not learn about chan-a activity")
	case <-time.After(100 * time.Millisecond):
	}
}
