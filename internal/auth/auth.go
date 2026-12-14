// Package auth generates and hashes machine tokens, admin tokens and invite codes.
package auth

import (
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base32"
	"encoding/hex"
	"strings"
)

func randString(n int) string {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		panic(err)
	}
	return strings.ToLower(base32.StdEncoding.WithPadding(base32.NoPadding).EncodeToString(b))
}

func NewMachineToken() string { return "mt_" + randString(32) }
func NewAdminToken() string   { return "at_" + randString(32) }
func NewInviteCode() string   { return "inv_" + randString(20) }
func NewMachineID() string    { return "m_" + randString(8) }
func NewLocalToken() string   { return randString(24) }

// Hash is the only form of a secret that is stored on the relay.
func Hash(secret string) string {
	h := sha256.Sum256([]byte(secret))
	return hex.EncodeToString(h[:])
}

func Equal(a, b string) bool { return subtle.ConstantTimeCompare([]byte(a), []byte(b)) == 1 }

// BearerToken extracts the token from an "Authorization: Bearer x" header value.
func BearerToken(h string) string {
	const p = "Bearer "
	if len(h) > len(p) && strings.EqualFold(h[:len(p)], p) {
		return strings.TrimSpace(h[len(p):])
	}
	return ""
}
