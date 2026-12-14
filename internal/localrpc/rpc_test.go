package localrpc

import (
	"context"
	"encoding/json"
	"os"
	"runtime"
	"testing"
	"time"
)

func TestCallRoundTripAndErrors(t *testing.T) {
	home, _ := os.MkdirTemp("", "an")
	defer os.RemoveAll(home)
	ln, err := Listen(home)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go Serve(ctx, ln, func(ctx context.Context, m string, p json.RawMessage) (any, *RPCError) {
		switch m {
		case "echo":
			var v map[string]any
			_ = json.Unmarshal(p, &v)
			return v, nil
		case "slow":
			select {
			case <-ctx.Done():
				return nil, &RPCError{Code: ErrGeneric, Message: "cancelled"}
			case <-time.After(5 * time.Second):
				return "late", nil
			}
		}
		return nil, &RPCError{Code: ErrRelayOffline, Message: "offline"}
	})
	var out map[string]any
	if err := Call(context.Background(), home, "echo", map[string]any{"a": 1}, &out); err != nil || out["a"] != float64(1) {
		t.Fatalf("%v %v", err, out)
	}
	err = Call(context.Background(), home, "nope", nil, nil)
	if re, ok := err.(*RPCError); !ok || re.Code != ErrRelayOffline {
		t.Fatalf("%v", err)
	}
	cctx, c2 := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer c2()
	start := time.Now()
	if err := Call(cctx, home, "slow", nil, nil); err == nil || time.Since(start) > 2*time.Second {
		t.Fatalf("slow call must be cancelled quickly: %v", err)
	}
	if runtime.GOOS != "windows" {
		st, err := os.Stat(SocketPath(home))
		if err != nil || st.Mode().Perm() != 0o600 {
			t.Fatalf("socket mode: %v %v", st, err)
		}
		if _, err := Listen(home); err == nil {
			t.Fatal("second listener must not steal a live socket")
		}
	}
}
