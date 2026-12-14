package protocol

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"unicode/utf8"
)

func TestEnvelopeRoundTrip(t *testing.T) {
	in := Envelope{ID: "01A", Channel: "shop", From: "backend", To: []string{"app", "web/orders"},
		Type: TypeNotify, Task: "T1", Hops: 2, Body: "xong", Ref: &Ref{Commit: "a1b2c3", Openapi: "docs/api.yaml"}}
	b, err := json.Marshal(in)
	if err != nil {
		t.Fatal(err)
	}
	var out Envelope
	if err := json.Unmarshal(b, &out); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(in, out) {
		t.Fatalf("mismatch\n%+v\n%+v", in, out)
	}
	var m map[string]any
	_ = json.Unmarshal(b, &m)
	if _, ok := m["reply_to"]; !ok || m["reply_to"] != nil {
		t.Fatalf("reply_to must serialize as null, got %v", m["reply_to"])
	}
	if _, ok := m["session_id"]; ok {
		t.Fatal("envelope must never carry session_id")
	}
}

func TestFrameRoundTrip(t *testing.T) {
	f := Frame{Type: "send", ReqID: "r1", ClientMsgID: "c1", To: []string{"app"}, MsgType: TypeAsk, Body: "hi", TimeoutSec: 60}
	var g Frame
	if err := json.Unmarshal(f.Marshal(), &g); err != nil || !reflect.DeepEqual(f, g) {
		t.Fatalf("%v %+v", err, g)
	}
}

func TestParseAddress(t *testing.T) {
	cases := []struct {
		in, role, sess string
		ok             bool
	}{
		{"backend", "backend", "inbox", true},
		{"backend/orders", "backend", "orders", true},
		{"*", "*", "", true},
		{"Back End", "", "", false},
		{"relay", "", "", false},
		{"a/B!", "", "", false},
		{"", "", "", false},
	}
	for _, c := range cases {
		r, s, err := ParseAddress(c.in)
		if (err == nil) != c.ok || r != c.role || s != c.sess {
			t.Errorf("%q => %q %q %v", c.in, r, s, err)
		}
	}
}

func TestValidateSend(t *testing.T) {
	if ValidateSend(TypeAsk, []string{"a", "b"}, "x") == nil {
		t.Error("ask with two targets must fail")
	}
	if ValidateSend(TypeAsk, []string{"*"}, "x") == nil {
		t.Error("ask to * must fail")
	}
	if ValidateSend(TypeNotify, []string{"a"}, "") == nil {
		t.Error("empty body must fail")
	}
	if ValidateSend("task_ready", []string{"a"}, "x") == nil {
		t.Error("machines may not send task_ready")
	}
	if err := ValidateSend(TypeNotify, []string{"*"}, "ok"); err != nil {
		t.Error(err)
	}
}

func TestFindSecret(t *testing.T) {
	bad := []string{"key sk-ant-api03-abcdefghijklmnopqrstuvwx", "AKIAABCDEFGHIJKLMNOP", "ANTHROPIC_API_KEY=abcdef123456",
		"-----BEGIN RSA PRIVATE KEY-----", "token: abcdefghijklmnop1234", "ghp_abcdefghijklmnopqrstuvwxyz0123456789"}
	for _, s := range bad {
		if ok, _ := FindSecret(s); !ok {
			t.Errorf("should flag %q", s)
		}
	}
	for _, s := range []string{"API /orders đã deploy", "commit a1b2c3d4", "dùng token máy để join"} {
		if ok, _ := FindSecret(s); ok {
			t.Errorf("false positive %q", s)
		}
	}
}

func TestTruncateUTF8NeverSplitsACharacter(t *testing.T) {
	s := strings.Repeat("việt", 100) // multi-byte characters
	for n := 0; n < len(s); n += 7 {
		got := TruncateUTF8(s, n)
		if len(got) > n || !utf8.ValidString(got) {
			t.Fatalf("n=%d: len %d valid=%v", n, len(got), utf8.ValidString(got))
		}
	}
	if TruncateUTF8("abc", 10) != "abc" {
		t.Fatal("short strings are untouched")
	}
}
