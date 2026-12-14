package web

import (
	"net/http"
	"sync"
	"testing"
	"time"
)

func TestLimiterReserveIsAtomicUnderConcurrency(t *testing.T) {
	l := newLimiter(10, time.Minute)
	var wg sync.WaitGroup
	var mu sync.Mutex
	pass := 0
	for i := 0; i < 200; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if l.allow("k") {
				mu.Lock()
				pass++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if pass != 10 {
		t.Fatalf("exactly 10 concurrent attempts may pass, got %d", pass)
	}
}

func TestLimiterRefundRestoresAttemptAndFreesKey(t *testing.T) {
	l := newLimiter(2, time.Minute)
	l.allow("k")
	l.refund("k")
	if _, ok := l.hits["k"]; ok {
		t.Fatal("an emptied key must be deleted so the map cannot grow")
	}
	l.allow("k")
	l.allow("k")
	if l.allow("k") {
		t.Fatal("third attempt must be refused")
	}
}

func TestClientIPOnlyTrustsForwardedForFromConfiguredProxy(t *testing.T) {
	s := &Server{proxies: parseProxies([]string{"10.0.0.0/8"})}
	req := func(remote, xff string) *http.Request {
		r, _ := http.NewRequest("GET", "/", nil)
		r.RemoteAddr = remote
		if xff != "" {
			r.Header.Set("X-Forwarded-For", xff)
		}
		return r
	}
	if got := s.clientIP(req("203.0.113.9:5000", "1.2.3.4")); got != "203.0.113.9" {
		t.Fatalf("header from an untrusted peer must be ignored, got %s", got)
	}
	if got := s.clientIP(req("10.1.1.1:5000", "6.6.6.6, 198.51.100.7, 10.2.2.2")); got != "198.51.100.7" {
		t.Fatalf("want the right-most non-proxy address, got %s", got)
	}
	if got := (&Server{}).clientIP(req("10.1.1.1:1", "1.2.3.4")); got != "10.1.1.1" {
		t.Fatalf("without trusted_proxies the header is ignored, got %s", got)
	}
}
