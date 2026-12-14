//go:build windows

package localrpc

import (
	"bufio"
	"crypto/subtle"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"agentnet/internal/auth"
)

// On Windows agentd listens on 127.0.0.1 with a random port. The port and a
// random token are written next to each other; the first line of every
// connection must be the token.

type authListener struct {
	net.Listener
	token string
	ready chan net.Conn
	errc  chan error
}

func newAuthListener(ln net.Listener, token string) *authListener {
	l := &authListener{Listener: ln, token: token, ready: make(chan net.Conn), errc: make(chan error, 1)}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				l.errc <- err
				return
			}
			go l.handshake(c) // one goroutine per connection: a silent client blocks only itself
		}
	}()
	return l
}

func (l *authListener) handshake(c net.Conn) {
	_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
	br := bufio.NewReaderSize(c, 256)
	line, err := br.ReadSlice('\n') // bounded by the 256-byte buffer
	if err != nil || subtle.ConstantTimeCompare([]byte(strings.TrimSpace(string(line))), []byte(l.token)) != 1 {
		c.Close()
		return
	}
	_ = c.SetReadDeadline(time.Time{})
	select {
	case l.ready <- &bufConn{Conn: c, r: br}:
	case <-time.After(5 * time.Second):
		c.Close()
	}
}

func (l *authListener) Accept() (net.Conn, error) {
	select {
	case c := <-l.ready:
		return c, nil
	case err := <-l.errc:
		return nil, err
	}
}

type bufConn struct {
	net.Conn
	r *bufio.Reader
}

func (b *bufConn) Read(p []byte) (int, error) { return b.r.Read(p) }

func Listen(home string) (net.Listener, error) {
	if err := os.MkdirAll(home, 0o700); err != nil {
		return nil, err
	}
	if err := restrictToCurrentUser(home); err != nil {
		return nil, err
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	tok := auth.NewLocalToken()
	port := strconv.Itoa(ln.Addr().(*net.TCPAddr).Port)
	if err := os.WriteFile(filepath.Join(home, "agentd.token"), []byte(tok), 0o600); err != nil {
		ln.Close()
		return nil, err
	}
	if err := os.WriteFile(filepath.Join(home, "agentd.port"), []byte(port), 0o600); err != nil {
		ln.Close()
		return nil, err
	}
	return newAuthListener(ln, tok), nil
}

func Dial(home string) (net.Conn, error) {
	pb, err := os.ReadFile(filepath.Join(home, "agentd.port"))
	if err != nil {
		return nil, err
	}
	tb, err := os.ReadFile(filepath.Join(home, "agentd.token"))
	if err != nil {
		return nil, err
	}
	c, err := net.Dial("tcp", "127.0.0.1:"+strings.TrimSpace(string(pb)))
	if err != nil {
		return nil, err
	}
	if _, err := c.Write([]byte(strings.TrimSpace(string(tb)) + "\n")); err != nil {
		c.Close()
		return nil, err
	}
	return c, nil
}

func SocketPath(home string) string { return filepath.Join(home, "agentd.port") }

// restrictToCurrentUser removes inherited permissions on the state directory and
// grants full control to the current user only: os modes such as 0700 have no
// effect on Windows, and the token file there is the only secret between a local
// process and the machine's identity.
func restrictToCurrentUser(dir string) error {
	user := os.Getenv("USERNAME")
	if d := os.Getenv("USERDOMAIN"); d != "" && user != "" {
		user = d + "\\" + user
	}
	if user == "" {
		return errors.New("cannot determine the current user to restrict the agentd directory")
	}
	out, err := exec.Command("icacls", dir, "/inheritance:r", "/grant:r", user+":(OI)(CI)F").CombinedOutput()
	if err != nil {
		return fmt.Errorf("icacls %s: %v: %s", dir, err, out)
	}
	return nil
}
