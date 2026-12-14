package auth

import (
	"strings"
	"testing"
)

func TestTokensAreUniqueAndHashed(t *testing.T) {
	seen := map[string]bool{}
	for i := 0; i < 200; i++ {
		for _, tok := range []string{NewMachineToken(), NewAdminToken(), NewInviteCode()} {
			if seen[tok] || len(tok) < 30 {
				t.Fatalf("weak or repeated token %q", tok)
			}
			seen[tok] = true
		}
	}
	if Hash("a") == Hash("b") || len(Hash("a")) != 64 || Hash("a") != Hash("a") {
		t.Fatal("hash")
	}
	if !strings.HasPrefix(NewMachineToken(), "mt_") || !strings.HasPrefix(NewAdminToken(), "at_") {
		t.Fatal("prefixes help secret scanners")
	}
}

func TestBearerToken(t *testing.T) {
	for in, want := range map[string]string{"Bearer abc": "abc", "bearer  abc ": "abc", "Basic abc": "", "": "", "Bearer ": ""} {
		if got := BearerToken(in); got != want {
			t.Errorf("%q => %q want %q", in, got, want)
		}
	}
}
