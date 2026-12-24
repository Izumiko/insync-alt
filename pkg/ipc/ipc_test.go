package ipc

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestCodec_LargeFrameAndNewlineRejection(t *testing.T) {
	cConn, sConn := net.Pipe()
	defer cConn.Close()
	defer sConn.Close()

	clientCodec := NewCodec(cConn)
	serverCodec := NewCodec(sConn)

	// Round-trip a payload larger than 256 KiB (well above bufio.Scanner's 64 KiB cap).
	const largeSize = 300 * 1024
	largeBody := strings.Repeat("a", largeSize)
	want := RemoteListTreeResult{
		Entries: []RemoteTreeEntry{
			{
				RelPath:  "dir/" + largeBody,
				RemoteID: "rid-1",
				IsDir:    false,
				Size:     largeSize,
			},
		},
	}

	var rawWritten bytes.Buffer
	writeErrCh := make(chan error, 1)
	go func() {
		writeErrCh <- clientCodec.WriteJSON(want)
	}()

	// Read raw wire bytes directly first to verify compact single-line NDJSON emission.
	buf := make([]byte, 32*1024)
	for {
		n, err := sConn.Read(buf)
		if n > 0 {
			rawWritten.Write(buf[:n])
			if bytes.HasSuffix(rawWritten.Bytes(), []byte("\n")) {
				break
			}
		}
		if err != nil {
			t.Fatalf("read raw frame: %v", err)
		}
	}
	if err := <-writeErrCh; err != nil {
		t.Fatalf("WriteJSON large frame: %v", err)
	}

	wire := rawWritten.Bytes()
	if !bytes.HasSuffix(wire, []byte("\n")) {
		t.Fatalf("expected frame terminated with newline")
	}
	line := wire[:len(wire)-1]
	if bytes.ContainsAny(line, "\r\n") {
		t.Fatalf("expected compact single-line NDJSON without embedded CR/LF")
	}
	if len(line) <= 256*1024 {
		t.Fatalf("expected frame > 256 KiB, got %d bytes", len(line))
	}

	// Verify codec ReadRawFrame round-trips > 256 KiB cleanly.
	go func() {
		writeErrCh <- clientCodec.WriteJSON(want)
	}()
	gotRaw, err := serverCodec.ReadRawFrame()
	if err != nil {
		t.Fatalf("ReadRawFrame large frame: %v", err)
	}
	if err := <-writeErrCh; err != nil {
		t.Fatalf("second WriteJSON large frame: %v", err)
	}
	var got RemoteListTreeResult
	if err := json.Unmarshal(gotRaw, &got); err != nil {
		t.Fatalf("unmarshal large frame: %v", err)
	}
	if len(got.Entries) != 1 || got.Entries[0].RelPath != want.Entries[0].RelPath {
		t.Fatalf("round-trip mismatch: got %d entries", len(got.Entries))
	}

	// Verify embedded raw newline inside json.RawMessage write is rejected.
	badRaw := Request{
		JSONRPC: JSONRPCVersion,
		ID:      json.RawMessage("1"),
		Method:  MethodDaemonPing,
		Params:  json.RawMessage("{\"a\":1}\n{\"b\":2}"),
	}
	if err := clientCodec.WriteJSON(badRaw); err == nil {
		t.Fatalf("expected WriteJSON to reject embedded newline in json.RawMessage")
	}

	// Verify oversized frame (> MaxFrameSize) is rejected on both WriteJSON and ReadRawFrame.
	oversized := map[string]string{
		"blob": strings.Repeat("x", MaxFrameSize+1),
	}
	if err := clientCodec.WriteJSON(oversized); !errors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("expected ErrFrameTooLarge on WriteJSON, got %v", err)
	}

	go func() {
		chunk := bytes.Repeat([]byte("y"), 64*1024)
		remaining := MaxFrameSize + 1024
		for remaining > 0 {
			n := len(chunk)
			if n > remaining {
				n = remaining
			}
			if _, werr := cConn.Write(chunk[:n]); werr != nil {
				return
			}
			remaining -= n
		}
		_, _ = cConn.Write([]byte("\n"))
	}()
	if _, err := serverCodec.ReadRawFrame(); !errors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("expected ErrFrameTooLarge on ReadRawFrame, got %v", err)
	}

	// Verify final frame without trailing newline at EOF is still returned.
	eClient, eServer := net.Pipe()
	eofCodec := NewCodec(eServer)
	go func() {
		_, _ = eClient.Write([]byte(`{"jsonrpc":"2.0","method":"event.state_changed"}`))
		_ = eClient.Close()
	}()
	finalFrame, err := eofCodec.ReadRawFrame()
	if err != nil {
		t.Fatalf("ReadRawFrame final EOF frame: %v", err)
	}
	if string(finalFrame) != `{"jsonrpc":"2.0","method":"event.state_changed"}` {
		t.Fatalf("unexpected final frame: %q", string(finalFrame))
	}
	if _, err := eofCodec.ReadRawFrame(); !errors.Is(err, io.EOF) {
		t.Fatalf("expected io.EOF after final frame, got %v", err)
	}
	_ = eofCodec.Close()
}

func TestClient_ConcurrentCallsAndInterleavedNotifications(t *testing.T) {
	cConn, sConn := net.Pipe()
	client := NewClient(cConn)
	serverCodec := NewCodec(sConn)

	const numCalls = 12
	serverDone := make(chan struct{})

	go func() {
		defer close(serverDone)
		defer serverCodec.Close()

		var reqs []Request
		for i := 0; i < numCalls; i++ {
			raw, err := serverCodec.ReadRawFrame()
			if err != nil {
				t.Errorf("server ReadRawFrame %d: %v", i, err)
				return
			}
			var req Request
			if err := json.Unmarshal(raw, &req); err != nil {
				t.Errorf("server unmarshal req %d: %v", i, err)
				return
			}
			reqs = append(reqs, req)
		}

		// Interleave notifications and respond out-of-order (reverse).
		for i := len(reqs) - 1; i >= 0; i-- {
			if i%2 == 0 {
				payload, _ := json.Marshal(StateChangedEvent{
					MappingID:  "map-1",
					State:      "syncing",
					OccurredAt: time.Now().UTC(),
				})
				if err := serverCodec.WriteJSON(Notification{
					JSONRPC: JSONRPCVersion,
					Method:  EventStateChanged,
					Params:  payload,
				}); err != nil {
					t.Errorf("server write notification: %v", err)
					return
				}
			}

			var p struct {
				Index int `json:"index"`
			}
			if err := json.Unmarshal(reqs[i].Params, &p); err != nil {
				t.Errorf("server unmarshal params: %v", err)
				return
			}
			resBytes, _ := json.Marshal(map[string]int{"index": p.Index})
			if err := serverCodec.WriteJSON(Response{
				JSONRPC: JSONRPCVersion,
				ID:      reqs[i].ID,
				Result:  resBytes,
			}); err != nil {
				t.Errorf("server write response %d: %v", i, err)
				return
			}
		}

		// Keep connection open briefly while client processes, then wait for close.
		_, _ = serverCodec.ReadRawFrame()
	}()

	var wg sync.WaitGroup
	errs := make(chan error, numCalls)
	for i := 0; i < numCalls; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			var res struct {
				Index int `json:"index"`
			}
			if err := client.Call(ctx, MethodDaemonPing, map[string]int{"index": idx}, &res); err != nil {
				errs <- err
				return
			}
			if res.Index != idx {
				errs <- errors.New("mismatched response id routing")
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent call failed: %v", err)
	}

	// Verify all 6 interleaved notifications arrived intact on Events().
	gotEvents := 0
	timeout := time.After(2 * time.Second)
	for gotEvents < numCalls/2 {
		select {
		case ev, ok := <-client.Events():
			if !ok {
				t.Fatalf("events channel closed early after %d events", gotEvents)
			}
			if ev.Method != EventStateChanged {
				t.Fatalf("unexpected event method: %s", ev.Method)
			}
			var payload StateChangedEvent
			if err := json.Unmarshal(ev.Params, &payload); err != nil {
				t.Fatalf("unmarshal event payload: %v", err)
			}
			if payload.MappingID != "map-1" || payload.State != "syncing" {
				t.Fatalf("unexpected event payload: %+v", payload)
			}
			gotEvents++
		case <-timeout:
			t.Fatalf("timed out waiting for notifications, got %d/%d", gotEvents, numCalls/2)
		}
	}

	if err := client.Close(); err != nil {
		t.Fatalf("client.Close: %v", err)
	}
	<-serverDone

	// Verify disconnect unblocks pending calls cleanly.
	cConn2, sConn2 := net.Pipe()
	client2 := NewClient(cConn2)
	sCodec2 := NewCodec(sConn2)
	pendingErrCh := make(chan error, 1)
	go func() {
		pendingErrCh <- client2.Call(context.Background(), MethodDaemonStatus, nil, nil)
	}()

	// Wait until request arrives at server, then drop the connection abruptly.
	if _, err := sCodec2.ReadRawFrame(); err != nil {
		t.Fatalf("read pending request: %v", err)
	}
	_ = sConn2.Close()

	select {
	case err := <-pendingErrCh:
		if err == nil {
			t.Fatalf("expected error on disconnect, got nil")
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("pending Call did not unblock on disconnect")
	}

	// Events channel must close after disconnect.
	select {
	case _, ok := <-client2.Events():
		if ok {
			t.Fatalf("expected closed events channel after disconnect")
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("events channel did not close on disconnect")
	}
	_ = client2.Close()
}

func TestClient_RPCErrorReturned(t *testing.T) {
	cConn, sConn := net.Pipe()
	client := NewClient(cConn)
	serverCodec := NewCodec(sConn)
	defer client.Close()
	defer serverCodec.Close()

	go func() {
		raw, err := serverCodec.ReadRawFrame()
		if err != nil {
			return
		}
		var req Request
		if err := json.Unmarshal(raw, &req); err != nil {
			return
		}
		_ = serverCodec.WriteJSON(Response{
			JSONRPC: JSONRPCVersion,
			ID:      req.ID,
			Error: &RPCError{
				Code:    CodePathOverlap,
				Message: "local root overlaps existing mapping",
			},
		})
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	err := client.Call(ctx, MethodMappingCreate, MappingCreateParams{LocalRoot: "C:\\a"}, nil)
	if err == nil {
		t.Fatalf("expected RPC error, got nil")
	}
	var rpcErr *RPCError
	if !errors.As(err, &rpcErr) {
		t.Fatalf("expected *RPCError via errors.As, got %T: %v", err, err)
	}
	if rpcErr.Code != CodePathOverlap {
		t.Fatalf("expected code %d, got %d", CodePathOverlap, rpcErr.Code)
	}
	if rpcErr.Message != "local root overlaps existing mapping" {
		t.Fatalf("unexpected message: %q", rpcErr.Message)
	}
}

func TestClient_PreCancelledContextSkipsWrite(t *testing.T) {
	cConn, sConn := net.Pipe()
	client := NewClient(cConn)
	defer client.Close()
	defer sConn.Close()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if err := client.Call(ctx, MethodDaemonPing, nil, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}

	if err := sConn.SetReadDeadline(time.Now().Add(100 * time.Millisecond)); err != nil {
		t.Fatalf("SetReadDeadline: %v", err)
	}
	buf := make([]byte, 1)
	n, err := sConn.Read(buf)
	if n != 0 {
		t.Fatalf("expected 0 bytes written on pre-cancelled context, read %d bytes", n)
	}
	var netErr net.Error
	if !errors.As(err, &netErr) || !netErr.Timeout() {
		t.Fatalf("expected read timeout proving no frame was written, got %v", err)
	}
}
