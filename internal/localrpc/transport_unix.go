//go:build !windows

package localrpc

import (
	"net"
	"os"
	"path/filepath"
)

// SocketPath is where agentd listens on macOS and Linux.
func SocketPath(home string) string { return filepath.Join(home, "agentd.sock") }

// Listen creates the Unix socket with mode 0600 inside a 0700 directory.
func Listen(home string) (net.Listener, error) {
	// The socket lives in a private directory, so even the instant between
	// bind and chmod is not reachable by other users. (No umask games: umask
	// is process-wide and would race with other goroutines creating files.)
	if err := os.MkdirAll(home, 0o700); err != nil {
		return nil, err
	}
	if err := os.Chmod(home, 0o700); err != nil {
		return nil, err
	}
	p := SocketPath(home)
	if c, err := net.Dial("unix", p); err == nil { // refuse to steal a live socket
		c.Close()
		return nil, os.ErrExist
	}
	_ = os.Remove(p)
	ln, err := net.Listen("unix", p)
	if err != nil {
		return nil, err
	}
	_ = os.Chmod(p, 0o600)
	return ln, nil
}

func Dial(home string) (net.Conn, error) { return net.Dial("unix", SocketPath(home)) }
