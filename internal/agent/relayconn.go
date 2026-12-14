package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"net/http"
	"time"

	"github.com/coder/websocket"

	"agentnet/internal/protocol"
)

var errOffline = errors.New("relay offline")

type pending struct {
	ch      chan protocol.Frame
	onReply func(protocol.Frame) // runs inside the read loop, before ch is signalled
}

type fatalError struct{ msg string }

func (e *fatalError) Error() string { return e.msg }

// relayLoop keeps one connection to the relay alive until ctx ends or the
// relay tells us not to come back.
func (d *Daemon) relayLoop(ctx context.Context) error {
	backoff := time.Second
	for ctx.Err() == nil {
		start := time.Now()
		err := d.connectOnce(ctx)
		d.setOffline()
		var ce websocket.CloseError
		if errors.As(err, &ce) {
			switch int(ce.Code) {
			case protocol.CloseUnauthorized:
				return &fatalError{"relay rejected our token (4401): it is wrong or revoked; run `agentd join` again"}
			case protocol.CloseReplaced:
				return &fatalError{"another connection with the same token replaced this one (4409); not reconnecting"}
			case protocol.CloseBadVersion:
				return &fatalError{"relay does not support protocol " + protocol.Subprotocol + " (4426); update agentd"}
			}
		}
		if ctx.Err() != nil {
			return nil
		}
		d.log.Printf("relay connection lost: %v (retry in %s)", err, backoff)
		if time.Since(start) > 30*time.Second {
			backoff = time.Second
		}
		wait := backoff/2 + time.Duration(rand.Int63n(int64(backoff)))
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(wait):
		}
		if backoff *= 2; backoff > 60*time.Second {
			backoff = 60 * time.Second
		}
	}
	return nil
}

func (d *Daemon) connectOnce(ctx context.Context) error {
	dctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	ws, _, err := websocket.Dial(dctx, d.Cfg.Relay.URL, &websocket.DialOptions{
		Subprotocols: []string{protocol.Subprotocol},
		HTTPHeader:   http.Header{"Authorization": {"Bearer " + d.Cfg.Relay.Token}},
	})
	cancel()
	if err != nil {
		return err
	}
	ws.SetReadLimit(1 << 20)
	defer ws.CloseNow()

	hctx, hc := context.WithTimeout(ctx, 15*time.Second)
	_, data, err := ws.Read(hctx)
	hc()
	if err != nil {
		return err
	}
	var hello protocol.Frame
	if json.Unmarshal(data, &hello) != nil || hello.Type != "hello" {
		return fmt.Errorf("expected hello, got %s", string(data))
	}
	if err := d.writeFrame(ctx, ws, protocol.Frame{Type: "register", Sessions: d.sessionList()}); err != nil {
		return err
	}
	done := make(chan struct{})
	defer close(done)
	for {
		_, data, err := ws.Read(ctx)
		if err != nil {
			return err
		}
		var f protocol.Frame
		if err := json.Unmarshal(data, &f); err != nil {
			continue
		}
		switch f.Type {
		case "ready":
			d.mu.Lock()
			d.ws, d.online, d.connDone = ws, true, done
			d.mu.Unlock()
			d.log.Printf("connected to relay as %s/%s (%d pending)", hello.Channel, hello.Role, f.PendingCount)
			go d.flushOutbox(ctx)
		case "deliver":
			if f.Envelope != nil {
				d.onDeliver(ctx, ws, *f.Envelope)
			}
		case "ask_expired":
			d.resolveAsk(f.MessageID, askResult{Status: "expired"})
		default:
			d.mu.Lock()
			p := d.reqs[f.ReqID]
			d.mu.Unlock()
			if p != nil && f.ReqID != "" {
				if p.onReply != nil {
					p.onReply(f)
				}
				select {
				case p.ch <- f:
				default:
				}
			}
		}
	}
}

func (d *Daemon) setOffline() {
	d.mu.Lock()
	d.online, d.ws, d.connDone = false, nil, nil
	d.mu.Unlock()
}

func (d *Daemon) writeFrame(ctx context.Context, ws *websocket.Conn, f protocol.Frame) error {
	d.wmu.Lock()
	defer d.wmu.Unlock()
	wctx, c := context.WithTimeout(ctx, 10*time.Second)
	defer c()
	return ws.Write(wctx, websocket.MessageText, f.Marshal())
}

// request sends f and waits for the reply carrying the same req_id.
func (d *Daemon) request(ctx context.Context, f protocol.Frame, onReply func(protocol.Frame)) (protocol.Frame, error) {
	d.mu.Lock()
	ws, on, gone := d.ws, d.online, d.connDone
	d.reqSeq++
	f.ReqID = fmt.Sprintf("q%d", d.reqSeq)
	p := &pending{ch: make(chan protocol.Frame, 1), onReply: onReply}
	if on {
		d.reqs[f.ReqID] = p
	}
	d.mu.Unlock()
	if !on {
		return protocol.Frame{}, errOffline
	}
	defer func() { d.mu.Lock(); delete(d.reqs, f.ReqID); d.mu.Unlock() }()
	if err := d.writeFrame(ctx, ws, f); err != nil {
		return protocol.Frame{}, errOffline
	}
	select {
	case r := <-p.ch:
		return r, nil
	case <-gone:
		return protocol.Frame{}, errOffline
	case <-ctx.Done():
		return protocol.Frame{}, ctx.Err()
	case <-time.After(30 * time.Second):
		return protocol.Frame{}, errors.New("relay did not answer in 30s")
	}
}

func (d *Daemon) isOnline() bool { d.mu.Lock(); defer d.mu.Unlock(); return d.online }

func (d *Daemon) pushSessions(ctx context.Context) {
	d.mu.Lock()
	ws, on := d.ws, d.online
	d.mu.Unlock()
	if on {
		_ = d.writeFrame(ctx, ws, protocol.Frame{Type: "session_update", Sessions: d.sessionList()})
	}
}

// flushOutbox resends messages that were queued while the relay was away.
func (d *Daemon) flushOutbox(ctx context.Context) {
	rows, err := d.db.Query(`SELECT client_msg_id, frame_json FROM outbox ORDER BY created_at, client_msg_id`)
	if err != nil {
		return
	}
	type item struct{ id, js string }
	var items []item
	for rows.Next() {
		var it item
		_ = rows.Scan(&it.id, &it.js)
		items = append(items, it)
	}
	rows.Close()
	for _, it := range items {
		var f protocol.Frame
		if json.Unmarshal([]byte(it.js), &f) != nil {
			_, _ = d.db.Exec(`DELETE FROM outbox WHERE client_msg_id=?`, it.id)
			continue
		}
		r, err := d.request(ctx, f, nil)
		if err != nil {
			return // still offline; try again after the next reconnect
		}
		if r.Type == "error" {
			d.log.Printf("queued message %s rejected by relay: %s: %s", it.id, r.Code, r.Message)
		}
		_, _ = d.db.Exec(`DELETE FROM outbox WHERE client_msg_id=?`, it.id)
	}
}
