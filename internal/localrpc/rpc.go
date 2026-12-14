// Package localrpc is the JSON-RPC 2.0 (one JSON object per line) channel
// between agentd and its local clients (bridge, relayctl).
package localrpc

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"sync"
)

const (
	ErrRelayOffline = -32001
	ErrLimit        = -32002
	ErrTimeout      = -32003
	ErrGeneric      = -32000
)

type Request struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type RPCError struct {
	Code    int             `json:"code"`
	Message string          `json:"message"`
	Data    json.RawMessage `json:"data,omitempty"`
}

func (e *RPCError) Error() string { return fmt.Sprintf("rpc error %d: %s", e.Code, e.Message) }

type Response struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  any             `json:"result,omitempty"`
	Error   *RPCError       `json:"error,omitempty"`
}

// Handler serves one method. ctx is cancelled when the client disconnects.
type Handler func(ctx context.Context, method string, params json.RawMessage) (any, *RPCError)

const maxLine = 1 << 20

// Serve accepts connections on ln until it is closed.
func Serve(ctx context.Context, ln net.Listener, h Handler) error {
	go func() { <-ctx.Done(); ln.Close() }()
	for {
		c, err := ln.Accept()
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return nil
			}
			return err
		}
		go serveConn(ctx, c, h)
	}
}

func serveConn(parent context.Context, c net.Conn, h Handler) {
	defer c.Close()
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	var wmu sync.Mutex
	write := func(r Response) {
		r.JSONRPC = "2.0"
		b, _ := json.Marshal(r)
		wmu.Lock()
		defer wmu.Unlock()
		_, _ = c.Write(append(b, '\n'))
	}
	sc := bufio.NewScanner(c)
	sc.Buffer(make([]byte, 64*1024), maxLine)
	for sc.Scan() {
		var req Request
		if err := json.Unmarshal(sc.Bytes(), &req); err != nil || req.Method == "" {
			write(Response{ID: json.RawMessage("null"), Error: &RPCError{Code: -32700, Message: "parse error"}})
			continue
		}
		go func(req Request) {
			res, rerr := h(ctx, req.Method, req.Params)
			if len(req.ID) == 0 {
				return // notification
			}
			if rerr != nil {
				write(Response{ID: req.ID, Error: rerr})
				return
			}
			write(Response{ID: req.ID, Result: res})
		}(req)
	}
}

// Call performs one request over a fresh connection and decodes the result.
func Call(ctx context.Context, home, method string, params, result any) error {
	c, err := Dial(home)
	if err != nil {
		return &RPCError{Code: ErrRelayOffline, Message: "cannot reach agentd: " + err.Error()}
	}
	defer c.Close()
	stop := context.AfterFunc(ctx, func() { c.Close() })
	defer stop()
	pb, _ := json.Marshal(params)
	rb, _ := json.Marshal(Request{JSONRPC: "2.0", ID: json.RawMessage("1"), Method: method, Params: pb})
	if _, err := c.Write(append(rb, '\n')); err != nil {
		return err
	}
	sc := bufio.NewScanner(c)
	sc.Buffer(make([]byte, 64*1024), maxLine)
	if !sc.Scan() {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return errors.New("agentd closed the connection")
	}
	var resp struct {
		Result json.RawMessage `json:"result"`
		Error  *RPCError       `json:"error"`
	}
	if err := json.Unmarshal(sc.Bytes(), &resp); err != nil {
		return err
	}
	if resp.Error != nil {
		return resp.Error
	}
	if result != nil && len(resp.Result) > 0 {
		return json.Unmarshal(resp.Result, result)
	}
	return nil
}
