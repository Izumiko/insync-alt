package rpc

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync"
	"time"

	"insync-alt/internal/backend"
	"insync-alt/internal/backend/credentials"
	"insync-alt/internal/backend/rcloneadapter"
	"insync-alt/internal/engine"
	"insync-alt/internal/state"
	"insync-alt/pkg/ipc"
)

const maxCompletedOAuth = 64

var allEventNames = []string{
	ipc.EventStateChanged,
	ipc.EventTransferProgress,
	ipc.EventConflictDetected,
	ipc.EventConflictResolved,
	ipc.EventActivityAdded,
}

// Options configures an IPC RPC Server.
type Options struct {
	Store             *state.Store
	Vault             credentials.CredentialStore
	StoreFactory      engine.StoreFactory
	Discoverer        backend.DriveDiscoverer
	InvalidateAccount func(accountID string)
	OAuth             *rcloneadapter.OAuthService
	Coordinator       *engine.Coordinator
	ProgressBus       *engine.ProgressBus
	Version           string
	DataDir           string
	Endpoint          string
	Logger            *slog.Logger
	OnShutdown        func()
}

type postWriteFunc func(writeOK bool)
type handlerFunc func(ctx context.Context, cc *connState, rawParams json.RawMessage) (any, postWriteFunc, *ipc.RPCError)

type connState struct {
	codec *ipc.Codec

	subMu     sync.Mutex
	subCancel context.CancelFunc
	subUnsub  func()
}

func (cc *connState) clearSubscription() {
	cc.subMu.Lock()
	cancel := cc.subCancel
	unsub := cc.subUnsub
	cc.subCancel = nil
	cc.subUnsub = nil
	cc.subMu.Unlock()

	if cancel != nil {
		cancel()
	}
	if unsub != nil {
		unsub()
	}
}

func (cc *connState) setSubscription(cancel context.CancelFunc, unsub func()) {
	cc.subMu.Lock()
	oldCancel := cc.subCancel
	oldUnsub := cc.subUnsub
	cc.subCancel = cancel
	cc.subUnsub = unsub
	cc.subMu.Unlock()

	if oldCancel != nil {
		oldCancel()
	}
	if oldUnsub != nil {
		oldUnsub()
	}
}

type completedOAuthRecord struct {
	sessionID string
	accountID string
	acct      state.Account
	err       error
}

// Server serves JSON-RPC 2.0 requests and event push notifications over NDJSON IPC connections.
type Server struct {
	store          *state.Store
	vault          credentials.CredentialStore
	storeFactory   engine.StoreFactory
	discoverer     backend.DriveDiscoverer
	invalidateAcct func(accountID string)
	oauth          *rcloneadapter.OAuthService
	coord          *engine.Coordinator
	bus            *engine.ProgressBus
	version        string
	dataDir        string
	endpoint       string
	logger         *slog.Logger
	onShutdown     func()
	startedAt      time.Time

	ctx    context.Context
	cancel context.CancelFunc

	shutdownOnce sync.Once
	handlers     map[string]handlerFunc

	mu             sync.Mutex
	closed         bool
	listeners      map[net.Listener]struct{}
	conns          map[net.Conn]struct{}
	oauthSessions      map[string]*pendingOAuth
	reservedAccountIDs map[string]struct{}
	completedOAuth     []completedOAuthRecord
	wg             sync.WaitGroup
}

// NewServer validates opts and constructs a Server with all 32 IPC RPC handlers registered.
func NewServer(opts Options) (*Server, error) {
	if opts.Store == nil {
		return nil, errors.New("rpc: Options.Store cannot be nil")
	}
	if opts.Vault == nil {
		return nil, errors.New("rpc: Options.Vault cannot be nil")
	}
	if opts.Coordinator == nil {
		return nil, errors.New("rpc: Options.Coordinator cannot be nil")
	}

	bus := opts.ProgressBus
	if bus == nil {
		bus = opts.Coordinator.ProgressBus()
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}

	ctx, cancel := context.WithCancel(context.Background())
	s := &Server{
		store:          opts.Store,
		vault:          opts.Vault,
		storeFactory:   opts.StoreFactory,
		discoverer:     opts.Discoverer,
		invalidateAcct: opts.InvalidateAccount,
		oauth:          opts.OAuth,
		coord:          opts.Coordinator,
		bus:            bus,
		version:        opts.Version,
		dataDir:        opts.DataDir,
		endpoint:       opts.Endpoint,
		logger:         logger,
		onShutdown:     opts.OnShutdown,
		startedAt:      time.Now().UTC(),
		ctx:            ctx,
		cancel:         cancel,
		listeners:      make(map[net.Listener]struct{}),
		conns:          make(map[net.Conn]struct{}),
		oauthSessions:      make(map[string]*pendingOAuth),
		reservedAccountIDs: make(map[string]struct{}),
	}

	s.handlers = map[string]handlerFunc{
		ipc.MethodDaemonPing:      s.handleDaemonPing,
		ipc.MethodDaemonStatus:    s.handleDaemonStatus,
		ipc.MethodDaemonSubscribe: s.handleDaemonSubscribe,
		ipc.MethodDaemonShutdown:  s.handleDaemonShutdown,

		ipc.MethodAccountList:          s.handleAccountList,
		ipc.MethodAccountStartOAuth:    s.handleAccountStartOAuth,
		ipc.MethodAccountCompleteOAuth: s.handleAccountCompleteOAuth,
		ipc.MethodAccountAddWebDAV:     s.handleAccountAddWebDAV,
		ipc.MethodAccountRemove:        s.handleAccountRemove,
		ipc.MethodAccountReauth:        s.handleAccountReauth,
		ipc.MethodAccountSetProxy:      s.handleAccountSetProxy,

		ipc.MethodMappingList:   s.handleMappingList,
		ipc.MethodMappingCreate: s.handleMappingCreate,
		ipc.MethodMappingUpdate: s.handleMappingUpdate,
		ipc.MethodMappingDelete: s.handleMappingDelete,
		ipc.MethodMappingPause:  s.handleMappingPause,
		ipc.MethodMappingResume: s.handleMappingResume,

		ipc.MethodRemoteListDrives:  s.handleRemoteListDrives,
		ipc.MethodRemoteSearchSites: s.handleRemoteSearchSites,
		ipc.MethodRemoteListTree:    s.handleRemoteListTree,
		ipc.MethodSelectiveSyncGet:  s.handleSelectiveSyncGet,
		ipc.MethodSelectiveSyncSet: s.handleSelectiveSyncSet,
		ipc.MethodIgnoreGet:        s.handleIgnoreGet,
		ipc.MethodIgnoreSet:        s.handleIgnoreSet,

		ipc.MethodConflictList:      s.handleConflictList,
		ipc.MethodConflictResolve:   s.handleConflictResolve,
		ipc.MethodConflictSetPolicy: s.handleConflictSetPolicy,
		ipc.MethodActivityList:      s.handleActivityList,

		ipc.MethodSyncTriggerScan: s.handleSyncTriggerScan,
		ipc.MethodSyncPauseAll:    s.handleSyncPauseAll,
		ipc.MethodSyncResumeAll:   s.handleSyncResumeAll,
		ipc.MethodSyncRetryAll:    s.handleSyncRetryAll,
	}
	return s, nil
}

// Serve accepts connections on ln until ctx or Close cancels the server.
func (s *Server) Serve(ctx context.Context, ln net.Listener) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if ln == nil {
		return errors.New("rpc: listener cannot be nil")
	}

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		_ = ln.Close()
		return nil
	}
	s.listeners[ln] = struct{}{}
	s.mu.Unlock()

	runCtx, cancelRun := context.WithCancel(ctx)
	stopWatch := make(chan struct{})
	go func() {
		select {
		case <-runCtx.Done():
		case <-s.ctx.Done():
		case <-stopWatch:
			return
		}
		_ = ln.Close()
	}()

	defer func() {
		close(stopWatch)
		cancelRun()
		s.mu.Lock()
		delete(s.listeners, ln)
		s.mu.Unlock()
		_ = ln.Close()
	}()

	for {
		conn, err := ln.Accept()
		if err != nil {
			if runCtx.Err() != nil || s.ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return nil
			}
			return err
		}

		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			_ = conn.Close()
			return nil
		}
		s.wg.Add(1)
		s.mu.Unlock()

		go func(c net.Conn) {
			defer s.wg.Done()
			s.ServeConn(runCtx, c)
		}(conn)
	}
}

// ServeConn handles JSON-RPC 2.0 requests and optional event streaming on a single connection.
// An immediate EOF before any frame is received (e.g. single-instance pipe probes) returns quietly.
func (s *Server) ServeConn(ctx context.Context, conn net.Conn) {
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		_ = conn.Close()
		return
	}
	s.conns[conn] = struct{}{}
	s.mu.Unlock()

	cc := &connState{codec: ipc.NewCodec(conn)}
	defer func() {
		cc.clearSubscription()
		s.mu.Lock()
		delete(s.conns, conn)
		s.mu.Unlock()
		_ = cc.codec.Close()
	}()

	callCtx, cancelCall := context.WithCancel(ctx)
	stopConnWatch := make(chan struct{})
	go func() {
		select {
		case <-callCtx.Done():
		case <-s.ctx.Done():
			cancelCall()
		case <-stopConnWatch:
			return
		}
		_ = conn.Close()
	}()
	defer func() {
		close(stopConnWatch)
		cancelCall()
	}()

	const maxConcurrentConnCalls = 32
	sem := make(chan struct{}, maxConcurrentConnCalls)
	var connWg sync.WaitGroup
	defer connWg.Wait()

	handledAny := false
	for {
		raw, err := cc.codec.ReadRawFrame()
		if err != nil {
			if errors.Is(err, io.EOF) {
				return
			}
			cancelCall()
			if errors.Is(err, net.ErrClosed) || callCtx.Err() != nil || s.ctx.Err() != nil {
				return
			}
			if errors.Is(err, ipc.ErrFrameTooLarge) || errors.Is(err, ipc.ErrInvalidFrame) {
				_ = writeErrorResponse(cc.codec, nullID(), ipc.CodeInvalidRequest, err.Error())
				return
			}
			if handledAny {
				s.logger.Debug("ipc read error", "error", redactMessage(err.Error()))
			}
			return
		}

		trimmed := bytes.TrimSpace(raw)
		if len(trimmed) == 0 {
			continue
		}
		handledAny = true

		if !json.Valid(trimmed) {
			_ = writeErrorResponse(cc.codec, nullID(), ipc.CodeParseError, "invalid JSON")
			continue
		}
		if trimmed[0] != '{' {
			_ = writeErrorResponse(cc.codec, nullID(), ipc.CodeInvalidRequest, "request must be a JSON object")
			continue
		}

		var req ipc.Request
		if err := json.Unmarshal(trimmed, &req); err != nil {
			_ = writeErrorResponse(cc.codec, nullID(), ipc.CodeInvalidRequest, "invalid JSON-RPC request envelope")
			continue
		}

		idBytes := bytes.TrimSpace(req.ID)
		hasIDField := len(idBytes) > 0
		if hasIDField && !isValidRequestID(idBytes) {
			_ = writeErrorResponse(cc.codec, nullID(), ipc.CodeInvalidRequest, "invalid JSON-RPC request id")
			continue
		}

		respID := nullID()
		if hasIDField {
			respID = append(json.RawMessage(nil), idBytes...)
		}

		if req.JSONRPC != ipc.JSONRPCVersion || strings.TrimSpace(req.Method) == "" {
			_ = writeErrorResponse(cc.codec, respID, ipc.CodeInvalidRequest, "invalid jsonrpc version or missing method")
			continue
		}

		handler, ok := s.handlers[req.Method]
		if !ok {
			if hasIDField {
				_ = writeErrorResponse(cc.codec, respID, ipc.CodeMethodNotFound, fmt.Sprintf("unknown method %q", req.Method))
			}
			s.logger.Info("ipc rpc", "method", req.Method, "code", ipc.CodeMethodNotFound, "latency_ms", int64(0))
			continue
		}

		select {
		case sem <- struct{}{}:
		case <-callCtx.Done():
			return
		case <-s.ctx.Done():
			cancelCall()
			return
		}

		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			<-sem
			cancelCall()
			return
		}
		connWg.Add(1)
		s.wg.Add(1)
		s.mu.Unlock()

		callMethod := req.Method
		callParams := append(json.RawMessage(nil), req.Params...)
		callID := respID
		wantResp := hasIDField

		go func() {
			defer func() {
				<-sem
				connWg.Done()
				s.wg.Done()
			}()

			start := time.Now()
			res, postWrite, rpcErr := handler(callCtx, cc, callParams)
			latencyMS := time.Since(start).Milliseconds()

			code := 0
			if rpcErr != nil {
				code = rpcErr.Code
				if code == ipc.CodeInternalError {
					s.logger.Error("ipc rpc", "method", callMethod, "code", code, "latency_ms", latencyMS, "error", redactMessage(rpcErr.Message))
				} else {
					s.logger.Info("ipc rpc", "method", callMethod, "code", code, "latency_ms", latencyMS)
				}
			} else {
				s.logger.Info("ipc rpc", "method", callMethod, "code", code, "latency_ms", latencyMS)
			}

			writeOK := true
			if wantResp {
				var writeErr error
				if rpcErr != nil {
					writeErr = writeError(cc.codec, callID, rpcErr)
				} else {
					writeErr = writeResult(cc.codec, callID, res)
				}
				if writeErr != nil {
					writeOK = false
				}
			}
			if postWrite != nil {
				postWrite(writeOK)
			}
			if !writeOK {
				cancelCall()
				_ = conn.Close()
			}
		}()
	}
}

// Close cancels the server lifetime context, aborts active OAuth sessions and subscriptions,
// closes listeners and active connections, and waits for all background goroutines to exit.
func (s *Server) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		s.wg.Wait()
		return nil
	}
	s.closed = true
	listeners := make([]net.Listener, 0, len(s.listeners))
	for ln := range s.listeners {
		listeners = append(listeners, ln)
	}
	conns := make([]net.Conn, 0, len(s.conns))
	for c := range s.conns {
		conns = append(conns, c)
	}
	oauthIDs := make([]string, 0, len(s.oauthSessions))
	for id := range s.oauthSessions {
		oauthIDs = append(oauthIDs, id)
	}
	s.completedOAuth = nil
	s.mu.Unlock()

	s.cancel()

	if s.oauth != nil {
		for _, id := range oauthIDs {
			_ = s.oauth.CancelOAuth(id)
		}
	}
	for _, ln := range listeners {
		_ = ln.Close()
	}
	for _, c := range conns {
		_ = c.Close()
	}

	s.wg.Wait()
	return nil
}

func (s *Server) triggerShutdown() {
	s.shutdownOnce.Do(func() {
		if s.onShutdown != nil {
			s.onShutdown()
		}
	})
}

func (s *Server) invalidateAccount(accountID string) {
	if s.invalidateAcct != nil {
		s.invalidateAcct(accountID)
	}
}

func (s *Server) accountSecrets(ctx context.Context, accountID string) []string {
	if accountID == "" {
		return nil
	}
	if ctx == nil || ctx.Err() != nil {
		ctx = s.ctx
	}
	acct, err := s.store.GetAccount(ctx, accountID)
	if err != nil || acct.CredentialKey == "" {
		return nil
	}
	creds, err := s.vault.Get(acct.CredentialKey)
	if err != nil {
		return nil
	}
	return secretsFromCredentials(creds)
}

func (s *Server) secretsForMapping(ctx context.Context, mappingID string) []string {
	if ctx == nil || ctx.Err() != nil {
		ctx = s.ctx
	}
	if mappingID == "" {
		return s.allAccountSecrets(ctx)
	}
	m, err := s.store.GetMapping(ctx, mappingID)
	if err != nil {
		return s.allAccountSecrets(ctx)
	}
	return s.accountSecrets(ctx, m.AccountID)
}

func (s *Server) allAccountSecrets(ctx context.Context) []string {
	if ctx == nil || ctx.Err() != nil {
		ctx = s.ctx
	}
	accounts, err := s.store.ListAccounts(ctx)
	if err != nil {
		return nil
	}
	var out []string
	for _, acct := range accounts {
		if acct.CredentialKey == "" {
			continue
		}
		creds, err := s.vault.Get(acct.CredentialKey)
		if err != nil {
			continue
		}
		out = append(out, secretsFromCredentials(creds)...)
	}
	return out
}

func decodeParams(raw json.RawMessage, dst any, allowEmpty bool) *ipc.RPCError {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		if allowEmpty {
			return nil
		}
		return rpcError(ipc.CodeInvalidParams, "missing params")
	}
	if trimmed[0] != '{' {
		return rpcError(ipc.CodeInvalidParams, "params must be a JSON object")
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return rpcError(ipc.CodeInvalidParams, "invalid params: "+err.Error())
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return rpcError(ipc.CodeInvalidParams, "unexpected trailing data in params")
	}
	return nil
}

func nullID() json.RawMessage {
	return json.RawMessage("null")
}

func isValidRequestID(raw []byte) bool {
	if len(raw) == 0 || bytes.Equal(raw, []byte("null")) {
		return false
	}
	switch raw[0] {
	case '"':
		var s string
		return json.Unmarshal(raw, &s) == nil
	case '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
		var n json.Number
		return json.Unmarshal(raw, &n) == nil
	default:
		return false
	}
}

func writeResult(codec *ipc.Codec, id json.RawMessage, result any) error {
	var raw json.RawMessage
	if result == nil {
		raw = json.RawMessage("{}")
	} else {
		data, err := json.Marshal(result)
		if err != nil {
			return writeErrorResponse(codec, id, ipc.CodeInternalError, "marshal result failed")
		}
		raw = data
	}
	return codec.WriteJSON(ipc.Response{
		JSONRPC: ipc.JSONRPCVersion,
		ID:      id,
		Result:  raw,
	})
}

func writeError(codec *ipc.Codec, id json.RawMessage, rpcErr *ipc.RPCError) error {
	return codec.WriteJSON(ipc.Response{
		JSONRPC: ipc.JSONRPCVersion,
		ID:      id,
		Error:   rpcErr,
	})
}

func writeErrorResponse(codec *ipc.Codec, id json.RawMessage, code int, msg string) error {
	return writeError(codec, id, rpcError(code, msg))
}
