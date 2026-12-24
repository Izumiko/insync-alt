package ipc

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
)

const eventBufferSize = 256

type callResult struct {
	resp Response
	err  error
}

type inboundFrame struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params"`
	Result  json.RawMessage `json:"result"`
	Error   *RPCError       `json:"error"`
}

// Client multiplexes concurrent JSON-RPC 2.0 calls and incoming server notifications over one connection.
type Client struct {
	codec     *Codec
	events    chan Notification
	done      chan struct{}
	nextID    atomic.Uint64
	closeOnce sync.Once

	mu       sync.Mutex
	closed   bool
	closeErr error
	pending  map[string]chan callResult
}

// DialClient dials endpoint and returns a live bidirectional IPC Client.
func DialClient(ctx context.Context, endpoint string) (*Client, error) {
	conn, err := Dial(ctx, endpoint)
	if err != nil {
		return nil, err
	}
	return NewClient(conn), nil
}

// NewClient starts a bidirectional IPC Client over an established net.Conn.
func NewClient(conn net.Conn) *Client {
	c := &Client{
		codec:   NewCodec(conn),
		events:  make(chan Notification, eventBufferSize),
		done:    make(chan struct{}),
		pending: make(map[string]chan callResult),
	}
	go c.readLoop()
	return c
}

// Call invokes method with params (may be nil) and unmarshals the JSON result into resultOut (may be nil).
// Remote JSON-RPC errors are returned directly as *RPCError.
func (c *Client) Call(ctx context.Context, method string, params any, resultOut any) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	var rawParams json.RawMessage
	if params != nil {
		data, err := json.Marshal(params)
		if err != nil {
			return fmt.Errorf("ipc: marshal params for %s: %w", method, err)
		}
		rawParams = data
	}

	idNum := c.nextID.Add(1)
	idStr := strconv.FormatUint(idNum, 10)
	req := Request{
		JSONRPC: JSONRPCVersion,
		ID:      json.RawMessage(idStr),
		Method:  method,
		Params:  rawParams,
	}

	waitCh := make(chan callResult, 1)

	c.mu.Lock()
	if c.closed {
		err := c.closeErr
		c.mu.Unlock()
		if err == nil {
			err = net.ErrClosed
		}
		return err
	}
	c.pending[idStr] = waitCh
	c.mu.Unlock()

	if err := c.codec.WriteJSON(req); err != nil {
		c.removePending(idStr)
		return err
	}

	select {
	case <-ctx.Done():
		c.removePending(idStr)
		return ctx.Err()
	case outcome := <-waitCh:
		if outcome.err != nil {
			return outcome.err
		}
		resp := outcome.resp
		hasResult := len(bytes.TrimSpace(resp.Result)) > 0 && !bytes.Equal(bytes.TrimSpace(resp.Result), []byte("null"))
		if resp.Error != nil && hasResult {
			return errors.New("ipc: invalid response containing both result and error")
		}
		if resp.Error != nil {
			return resp.Error
		}
		if resultOut != nil && len(resp.Result) > 0 {
			if err := json.Unmarshal(resp.Result, resultOut); err != nil {
				return fmt.Errorf("ipc: unmarshal result for %s: %w", method, err)
			}
		}
		return nil
	}
}

// Events returns a receive-only channel carrying server push notifications.
// The channel is closed when the underlying connection closes.
func (c *Client) Events() <-chan Notification {
	return c.events
}

// Close closes the underlying connection, unblocks pending calls, and waits for the reader loop to exit.
func (c *Client) Close() error {
	var err error
	c.closeOnce.Do(func() {
		c.mu.Lock()
		if !c.closed {
			c.closed = true
			if c.closeErr == nil {
				c.closeErr = net.ErrClosed
			}
		}
		c.mu.Unlock()
		err = c.codec.Close()
	})
	<-c.done
	return err
}

func (c *Client) removePending(id string) {
	c.mu.Lock()
	delete(c.pending, id)
	c.mu.Unlock()
}

func (c *Client) readLoop() {
	var exitErr error
	defer func() {
		if exitErr == nil {
			exitErr = io.EOF
		}
		c.mu.Lock()
		if !c.closed {
			c.closed = true
		}
		if c.closeErr == nil {
			c.closeErr = exitErr
		}
		wakeErr := c.closeErr
		for id, ch := range c.pending {
			ch <- callResult{err: wakeErr}
			delete(c.pending, id)
		}
		c.mu.Unlock()

		close(c.events)
		_ = c.codec.Close()
		close(c.done)
	}()

	for {
		raw, err := c.codec.ReadRawFrame()
		if err != nil {
			exitErr = err
			return
		}
		var frame inboundFrame
		if err := json.Unmarshal(raw, &frame); err != nil {
			continue
		}

		idKey, hasID := canonicalID(frame.ID)
		if !hasID && frame.Method != "" {
			notif := Notification{
				JSONRPC: frame.JSONRPC,
				Method:  frame.Method,
				Params:  frame.Params,
			}
			select {
			case c.events <- notif:
			default:
			}
			continue
		}
		if !hasID {
			continue
		}

		c.mu.Lock()
		ch, ok := c.pending[idKey]
		if ok {
			delete(c.pending, idKey)
		}
		c.mu.Unlock()

		if ok {
			ch <- callResult{
				resp: Response{
					JSONRPC: frame.JSONRPC,
					ID:      frame.ID,
					Result:  frame.Result,
					Error:   frame.Error,
				},
			}
		}
	}
}

func canonicalID(raw json.RawMessage) (string, bool) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return "", false
	}
	var buf bytes.Buffer
	if err := json.Compact(&buf, trimmed); err != nil {
		return string(trimmed), true
	}
	return buf.String(), true
}
