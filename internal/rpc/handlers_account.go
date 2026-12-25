package rpc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"

	"insync-alt/internal/backend/credentials"
	"insync-alt/internal/backend/rcloneadapter"
	"insync-alt/internal/state"
	"insync-alt/pkg/ipc"
)

type pendingOAuth struct {
	sessionID   string
	accountID   string
	credKey     string
	provider    string
	displayName string
	isReauth    bool

	mu        sync.Mutex
	secrets   []string
	removed   atomic.Bool
	once      sync.Once
	finalAcct state.Account
	finalErr  error
	done      chan struct{}
}

func (p *pendingOAuth) getSecrets() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]string, len(p.secrets))
	copy(out, p.secrets)
	return out
}

func (p *pendingOAuth) clearSecrets() {
	p.mu.Lock()
	p.secrets = nil
	p.mu.Unlock()
}

func (s *Server) accountInfo(a state.Account) ipc.AccountInfo {
	proxy := ipc.ProxyInfo{Mode: rcloneadapter.ProxyModeDirect}
	if s.vault != nil && a.CredentialKey != "" {
		if creds, err := s.vault.Get(a.CredentialKey); err == nil {
			cfg, normErr := rcloneadapter.NormalizeProxyConfig(rcloneadapter.ProxyConfigFromCredentials(creds))
			if normErr == nil {
				proxy = ipc.ProxyInfo{
					Mode:        cfg.Mode,
					Address:     cfg.Address,
					Username:    cfg.Username,
					HasPassword: cfg.Password != "",
				}
			}
		}
	}
	return ipc.AccountInfo{
		ID:          a.ID,
		Provider:    a.Provider,
		DisplayName: a.DisplayName,
		Status:      a.Status,
		Proxy:       proxy,
		CreatedAt:   a.CreatedAt,
		UpdatedAt:   a.UpdatedAt,
	}
}

func resolveProxyInput(input *ipc.ProxyInput, existing *credentials.Credentials) (rcloneadapter.ProxyConfig, error) {
	if input == nil {
		if existing != nil {
			return rcloneadapter.NormalizeProxyConfig(rcloneadapter.ProxyConfigFromCredentials(*existing))
		}
		return rcloneadapter.ProxyConfig{Mode: rcloneadapter.ProxyModeDirect}, nil
	}

	mode := strings.ToLower(strings.TrimSpace(input.Mode))
	if mode == "" {
		mode = rcloneadapter.ProxyModeDirect
	}
	pass := input.Password
	if mode != rcloneadapter.ProxyModeDirect && pass == "" && !input.ClearPassword && existing != nil {
		pass = existing.ProxyPassword
	}
	return rcloneadapter.NormalizeProxyConfig(rcloneadapter.ProxyConfig{
		Mode:     mode,
		Address:  input.Address,
		Username: input.Username,
		Password: pass,
	})
}

func (s *Server) handleAccountList(ctx context.Context, _ *connState, rawParams json.RawMessage) (any, postWriteFunc, *ipc.RPCError) {
	var params struct{}
	if err := decodeParams(rawParams, &params, true); err != nil {
		return nil, nil, err
	}
	accounts, err := s.store.ListAccounts(ctx)
	if err != nil {
		return nil, nil, toRPCError(err)
	}
	out := make([]ipc.AccountInfo, 0, len(accounts))
	for _, a := range accounts {
		out = append(out, s.accountInfo(a))
	}
	return ipc.AccountListResult{Accounts: out}, nil, nil
}

func (s *Server) handleAccountStartOAuth(ctx context.Context, _ *connState, rawParams json.RawMessage) (any, postWriteFunc, *ipc.RPCError) {
	var params ipc.StartOAuthParams
	if err := decodeParams(rawParams, &params, false); err != nil {
		return nil, nil, err
	}

	reqSecrets := []string{params.ClientSecret}
	if params.Proxy != nil {
		reqSecrets = append(reqSecrets, params.Proxy.Password)
	}
	provider, err := rcloneadapter.NormalizeProvider(params.Provider)
	if err != nil || provider == "webdav" {
		return nil, nil, rpcError(ipc.CodeInvalidParams, "unsupported OAuth provider", reqSecrets...)
	}
	proxyCfg, err := resolveProxyInput(params.Proxy, nil)
	if err != nil {
		return nil, nil, toRPCError(err, reqSecrets...)
	}

	accountID := strings.TrimSpace(params.AccountID)
	explicitID := accountID != ""
	if !explicitID {
		accountID = uuid.NewString()
	}
	if !s.reserveAccountID(accountID) {
		return nil, nil, rpcError(ipc.CodeConflict, "account already exists or has a pending OAuth session", reqSecrets...)
	}
	transferred := false
	defer func() {
		if !transferred {
			s.releaseAccountID(accountID)
		}
	}()
	if explicitID {
		if _, err := s.store.GetAccount(ctx, accountID); err == nil {
			return nil, nil, rpcError(ipc.CodeConflict, "account already exists; use account.reauth", reqSecrets...)
		} else if !errors.Is(err, state.ErrNotFound) {
			return nil, nil, toRPCError(err, reqSecrets...)
		}
	}

	displayName := strings.TrimSpace(params.DisplayName)
	if displayName == "" {
		displayName = provider
	}

	credKey := "acct-" + accountID
	oauthReq := rcloneadapter.StartOAuthRequest{
		AccountKey:   credKey,
		Provider:     provider,
		ClientID:     params.ClientID,
		ClientSecret: params.ClientSecret,
		AuthURL:      params.AuthURL,
		TokenURL:     params.TokenURL,
		Region:       params.Region,
		Tenant:       params.Tenant,
		ListenAddr:   params.ListenAddr,
		Headless:     params.Headless,
		Proxy:        proxyCfg,
	}

	startRes, rpcErr := s.startOAuthSession(accountID, credKey, provider, displayName, false, oauthReq, reqSecrets)
	if rpcErr != nil {
		return nil, nil, rpcErr
	}
	transferred = true
	return *startRes, nil, nil
}

func (s *Server) handleAccountCompleteOAuth(ctx context.Context, _ *connState, rawParams json.RawMessage) (any, postWriteFunc, *ipc.RPCError) {
	var params ipc.CompleteOAuthParams
	if err := decodeParams(rawParams, &params, false); err != nil {
		return nil, nil, err
	}
	reqSecrets := []string{params.CodeOrCallbackURL}
	sessionID := strings.TrimSpace(params.SessionID)
	if sessionID == "" {
		return nil, nil, rpcError(ipc.CodeInvalidParams, "session_id is required", reqSecrets...)
	}
	if s.oauth == nil {
		return nil, nil, rpcError(ipc.CodeInvalidState, "oauth service is not configured", reqSecrets...)
	}

	p, completed, ok := s.lookupOAuthSession(sessionID)
	if !ok {
		return nil, nil, rpcError(ipc.CodeNotFound, "oauth session not found", reqSecrets...)
	}
	if completed != nil {
		if completed.err != nil {
			return nil, nil, toRPCError(completed.err, reqSecrets...)
		}
		return ipc.CompleteOAuthResult{Account: s.accountInfo(completed.acct)}, nil, nil
	}

	allSecrets := append(p.getSecrets(), reqSecrets...)
	creds, err := s.oauth.CompleteOAuth(ctx, rcloneadapter.CompleteOAuthRequest{
		SessionID:         sessionID,
		CodeOrCallbackURL: params.CodeOrCallbackURL,
	})
	if err != nil {
		if isOAuthValidationErr(err) {
			return nil, nil, rpcError(ipc.CodeInvalidParams, err.Error(), allSecrets...)
		}
		// If loopback completed right before CompleteOAuth claimed the session, wait for its single finalization.
		if strings.Contains(err.Error(), "not found or already closed") {
			select {
			case <-p.done:
				if p.finalErr != nil {
					return nil, nil, toRPCError(p.finalErr, allSecrets...)
				}
				return ipc.CompleteOAuthResult{Account: s.accountInfo(p.finalAcct)}, nil, nil
			case <-ctx.Done():
				return nil, nil, toRPCError(ctx.Err(), allSecrets...)
			}
		}
		acct, finErr := s.finalizeOAuth(p, rcloneadapter.OAuthResult{Err: err})
		if finErr != nil {
			return nil, nil, toRPCError(finErr, allSecrets...)
		}
		return ipc.CompleteOAuthResult{Account: s.accountInfo(acct)}, nil, nil
	}

	allSecrets = append(allSecrets, secretsFromCredentials(creds)...)
	acct, finErr := s.finalizeOAuth(p, rcloneadapter.OAuthResult{Credentials: creds})
	if finErr != nil {
		return nil, nil, toRPCError(finErr, allSecrets...)
	}
	return ipc.CompleteOAuthResult{Account: s.accountInfo(acct)}, nil, nil
}

func (s *Server) handleAccountAddWebDAV(ctx context.Context, _ *connState, rawParams json.RawMessage) (any, postWriteFunc, *ipc.RPCError) {
	var params ipc.AddWebDAVParams
	if err := decodeParams(rawParams, &params, false); err != nil {
		return nil, nil, err
	}
	reqSecrets := []string{params.Password, params.BearerToken}
	if params.Proxy != nil {
		reqSecrets = append(reqSecrets, params.Proxy.Password)
	}

	rawURL := strings.TrimSpace(params.URL)
	parsedURL, err := validateWebDAVURL(rawURL)
	if err != nil {
		return nil, nil, rpcError(ipc.CodeInvalidParams, err.Error(), reqSecrets...)
	}
	proxyCfg, err := resolveProxyInput(params.Proxy, nil)
	if err != nil {
		return nil, nil, toRPCError(err, reqSecrets...)
	}

	accountID := strings.TrimSpace(params.AccountID)
	explicitID := accountID != ""
	if !explicitID {
		accountID = uuid.NewString()
	}
	if !s.reserveAccountID(accountID) {
		return nil, nil, rpcError(ipc.CodeConflict, "account already exists or has a pending OAuth session", reqSecrets...)
	}
	defer s.releaseAccountID(accountID)
	if explicitID {
		if _, err := s.store.GetAccount(ctx, accountID); err == nil {
			return nil, nil, rpcError(ipc.CodeConflict, "account already exists", reqSecrets...)
		} else if !errors.Is(err, state.ErrNotFound) {
			return nil, nil, toRPCError(err, reqSecrets...)
		}
	}

	displayName := strings.TrimSpace(params.DisplayName)
	if displayName == "" {
		displayName = parsedURL.Host
	}
	vendor := strings.TrimSpace(params.Vendor)
	if vendor == "" {
		vendor = "other"
	}

	credKey := "acct-" + accountID
	creds := credentials.Credentials{
		WebDAVURL:         rawURL,
		WebDAVVendor:      vendor,
		WebDAVUser:        params.User,
		WebDAVPass:        params.Password,
		WebDAVBearerToken: params.BearerToken,
		ProxyMode:         proxyCfg.Mode,
		ProxyAddress:      proxyCfg.Address,
		ProxyUsername:     proxyCfg.Username,
		ProxyPassword:     proxyCfg.Password,
	}
	if err := s.vault.Set(credKey, creds); err != nil {
		return nil, nil, toRPCError(err, reqSecrets...)
	}

	created, err := s.store.CreateAccount(ctx, state.Account{
		ID:            accountID,
		Provider:      "webdav",
		DisplayName:   displayName,
		CredentialKey: credKey,
		Status:        "active",
	})
	if err != nil {
		if _, getErr := s.store.GetAccount(ctx, accountID); errors.Is(getErr, state.ErrNotFound) {
			_ = s.vault.Delete(credKey)
		}
		return nil, nil, toRPCError(err, reqSecrets...)
	}
	return ipc.AddWebDAVResult{Account: s.accountInfo(created)}, nil, nil
}

func (s *Server) handleAccountRemove(ctx context.Context, _ *connState, rawParams json.RawMessage) (any, postWriteFunc, *ipc.RPCError) {
	var params ipc.AccountRemoveParams
	if err := decodeParams(rawParams, &params, false); err != nil {
		return nil, nil, err
	}
	accountID := strings.TrimSpace(params.AccountID)
	if accountID == "" {
		return nil, nil, rpcError(ipc.CodeInvalidParams, "account_id is required")
	}

	acct, err := s.store.GetAccount(ctx, accountID)
	if err != nil {
		return nil, nil, toRPCError(err)
	}

	// Cancel any pending OAuth sessions for this account and wait for them to finish
	// before stopping mappings and deleting the account + vault entry.
	pending := s.detachOAuthSessionsForAccount(acct.ID)
	if s.oauth != nil {
		for _, p := range pending {
			_ = s.oauth.CancelOAuth(p.sessionID)
		}
	}
	for _, p := range pending {
		select {
		case <-p.done:
		case <-ctx.Done():
			return nil, nil, toRPCError(ctx.Err())
		}
	}

	mappings, err := s.store.ListMappings(ctx)
	if err != nil {
		return nil, nil, toRPCError(err)
	}
	// Stop all dependent mapping actors and flush BatchWriter before cascading SQLite delete.
	for _, m := range mappings {
		if m.AccountID == acct.ID {
			if err := s.coord.RemoveMapping(ctx, m.ID); err != nil {
				return nil, nil, toRPCError(err)
			}
		}
	}

	if err := s.store.DeleteAccount(ctx, acct.ID); err != nil {
		return nil, nil, toRPCError(err)
	}
	s.invalidateAccount(acct.ID)
	if err := s.vault.Delete(acct.CredentialKey); err != nil && !errors.Is(err, credentials.ErrNotFound) {
		return nil, nil, toRPCError(err)
	}
	return struct{}{}, nil, nil
}

func (s *Server) handleAccountReauth(ctx context.Context, _ *connState, rawParams json.RawMessage) (any, postWriteFunc, *ipc.RPCError) {
	var params ipc.AccountReauthParams
	if err := decodeParams(rawParams, &params, false); err != nil {
		return nil, nil, err
	}
	reqSecrets := []string{params.ClientSecret, params.Password, params.BearerToken}
	if params.Proxy != nil {
		reqSecrets = append(reqSecrets, params.Proxy.Password)
	}

	accountID := strings.TrimSpace(params.AccountID)
	if accountID == "" {
		return nil, nil, rpcError(ipc.CodeInvalidParams, "account_id is required", reqSecrets...)
	}

	acct, err := s.store.GetAccount(ctx, accountID)
	if err != nil {
		return nil, nil, toRPCError(err, reqSecrets...)
	}

	existingCreds, credErr := s.vault.Get(acct.CredentialKey)
	if credErr != nil && !errors.Is(credErr, credentials.ErrNotFound) {
		return nil, nil, toRPCError(credErr, reqSecrets...)
	}
	allSecrets := append(reqSecrets, secretsFromCredentials(existingCreds)...)

	provider, err := rcloneadapter.NormalizeProvider(acct.Provider)
	if err != nil {
		return nil, nil, toRPCError(err, allSecrets...)
	}

	proxyCfg, err := resolveProxyInput(params.Proxy, &existingCreds)
	if err != nil {
		return nil, nil, toRPCError(err, allSecrets...)
	}

	if provider == "webdav" {
		updatedCreds := existingCreds
		if rawURL := strings.TrimSpace(params.URL); rawURL != "" {
			if _, err := validateWebDAVURL(rawURL); err != nil {
				return nil, nil, rpcError(ipc.CodeInvalidParams, err.Error(), allSecrets...)
			}
			updatedCreds.WebDAVURL = rawURL
		}
		if strings.TrimSpace(updatedCreds.WebDAVURL) == "" {
			return nil, nil, rpcError(ipc.CodeInvalidParams, "webdav url is required", allSecrets...)
		}
		if v := strings.TrimSpace(params.Vendor); v != "" {
			updatedCreds.WebDAVVendor = v
		} else if updatedCreds.WebDAVVendor == "" {
			updatedCreds.WebDAVVendor = "other"
		}
		if params.User != "" {
			updatedCreds.WebDAVUser = params.User
		}
		if params.Password != "" {
			updatedCreds.WebDAVPass = params.Password
		}
		if params.BearerToken != "" {
			updatedCreds.WebDAVBearerToken = params.BearerToken
		}
		updatedCreds.ProxyMode = proxyCfg.Mode
		updatedCreds.ProxyAddress = proxyCfg.Address
		updatedCreds.ProxyUsername = proxyCfg.Username
		updatedCreds.ProxyPassword = proxyCfg.Password

		if err := s.vault.Set(acct.CredentialKey, updatedCreds); err != nil {
			return nil, nil, toRPCError(err, allSecrets...)
		}

		if dn := strings.TrimSpace(params.DisplayName); dn != "" {
			acct.DisplayName = dn
		}
		acct.Status = "active"
		updatedAcct, err := s.store.UpdateAccount(ctx, acct)
		if err != nil {
			var rollbackErr error
			if errors.Is(err, state.ErrNotFound) || errors.Is(credErr, credentials.ErrNotFound) {
				if delErr := s.vault.Delete(acct.CredentialKey); delErr != nil && !errors.Is(delErr, credentials.ErrNotFound) {
					rollbackErr = delErr
				}
			} else {
				rollbackErr = s.vault.Set(acct.CredentialKey, existingCreds)
			}
			return nil, nil, toRPCError(errors.Join(err, rollbackErr), allSecrets...)
		}

		s.invalidateAccount(updatedAcct.ID)
		if err := s.reloadAccountMappings(ctx, updatedAcct.ID); err != nil {
			return nil, nil, toRPCError(err, allSecrets...)
		}
		return ipc.AccountReauthResult{Account: s.accountInfo(updatedAcct)}, nil, nil
	}

	displayName := strings.TrimSpace(params.DisplayName)
	if displayName == "" {
		displayName = acct.DisplayName
	}
	oauthReq := rcloneadapter.StartOAuthRequest{
		AccountKey:   acct.CredentialKey,
		Provider:     provider,
		ClientID:     firstNonEmpty(params.ClientID, existingCreds.ClientID),
		ClientSecret: firstNonEmpty(params.ClientSecret, existingCreds.ClientSecret),
		AuthURL:      firstNonEmpty(params.AuthURL, existingCreds.AuthURL),
		TokenURL:     firstNonEmpty(params.TokenURL, existingCreds.TokenURL),
		Region:       firstNonEmpty(params.Region, existingCreds.Region),
		Tenant:       firstNonEmpty(params.Tenant, existingCreds.Tenant),
		ListenAddr:   params.ListenAddr,
		Headless:     params.Headless,
		Proxy:        proxyCfg,
	}

	startRes, rpcErr := s.startOAuthSession(acct.ID, acct.CredentialKey, provider, displayName, true, oauthReq, allSecrets)
	if rpcErr != nil {
		return nil, nil, rpcErr
	}
	return ipc.AccountReauthResult{
		Account: s.accountInfo(acct),
		OAuth:   startRes,
	}, nil, nil
}

func (s *Server) handleAccountSetProxy(ctx context.Context, _ *connState, rawParams json.RawMessage) (any, postWriteFunc, *ipc.RPCError) {
	var params ipc.AccountSetProxyParams
	if err := decodeParams(rawParams, &params, false); err != nil {
		return nil, nil, err
	}
	var reqSecrets []string
	if params.Proxy != nil {
		reqSecrets = append(reqSecrets, params.Proxy.Password)
	}

	accountID := strings.TrimSpace(params.AccountID)
	if accountID == "" {
		return nil, nil, rpcError(ipc.CodeInvalidParams, "account_id is required", reqSecrets...)
	}
	if params.Proxy == nil {
		return nil, nil, rpcError(ipc.CodeInvalidParams, "proxy is required", reqSecrets...)
	}

	acct, err := s.store.GetAccount(ctx, accountID)
	if err != nil {
		return nil, nil, toRPCError(err, reqSecrets...)
	}

	existingCreds, credErr := s.vault.Get(acct.CredentialKey)
	if credErr != nil {
		return nil, nil, toRPCError(credErr, reqSecrets...)
	}
	allSecrets := append(reqSecrets, secretsFromCredentials(existingCreds)...)

	proxyCfg, err := resolveProxyInput(params.Proxy, &existingCreds)
	if err != nil {
		return nil, nil, toRPCError(err, allSecrets...)
	}

	updatedCreds := existingCreds
	updatedCreds.ProxyMode = proxyCfg.Mode
	updatedCreds.ProxyAddress = proxyCfg.Address
	updatedCreds.ProxyUsername = proxyCfg.Username
	updatedCreds.ProxyPassword = proxyCfg.Password

	if err := s.vault.Set(acct.CredentialKey, updatedCreds); err != nil {
		return nil, nil, toRPCError(err, allSecrets...)
	}

	updatedAcct, err := s.store.UpdateAccount(ctx, acct)
	if err != nil {
		rollbackErr := s.vault.Set(acct.CredentialKey, existingCreds)
		return nil, nil, toRPCError(errors.Join(err, rollbackErr), allSecrets...)
	}

	s.invalidateAccount(updatedAcct.ID)
	if err := s.reloadAccountMappings(ctx, updatedAcct.ID); err != nil {
		return nil, nil, toRPCError(err, allSecrets...)
	}
	return ipc.AccountSetProxyResult{Account: s.accountInfo(updatedAcct)}, nil, nil
}

func (s *Server) startOAuthSession(
	accountID, credKey, provider, displayName string,
	isReauth bool,
	req rcloneadapter.StartOAuthRequest,
	secrets []string,
) (*ipc.StartOAuthResult, *ipc.RPCError) {
	if s.oauth == nil {
		return nil, rpcError(ipc.CodeInvalidState, "oauth service is not configured", secrets...)
	}

	// Pass server lifetime context s.ctx (NOT per-request RPC context) so the loopback
	// HTTP listener remains alive after account.start_oauth / account.reauth returns.
	sess, err := s.oauth.StartOAuth(s.ctx, req)
	if err != nil {
		return nil, toRPCError(err, secrets...)
	}

	p := &pendingOAuth{
		sessionID:   sess.SessionID,
		accountID:   accountID,
		credKey:     credKey,
		provider:    provider,
		displayName: displayName,
		isReauth:    isReauth,
		secrets:     append([]string(nil), secrets...),
		done:        make(chan struct{}),
	}

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		_ = s.oauth.CancelOAuth(sess.SessionID)
		return nil, rpcError(ipc.CodeInvalidState, "server is shutting down", secrets...)
	}
	s.oauthSessions[sess.SessionID] = p
	s.wg.Add(1)
	s.mu.Unlock()

	go func() {
		defer s.wg.Done()
		res, ok := <-sess.ResultCh
		if !ok {
			res = rcloneadapter.OAuthResult{Err: context.Canceled}
		}
		_, _ = s.finalizeOAuth(p, res)
	}()

	return &ipc.StartOAuthResult{
		SessionID:      sess.SessionID,
		AccountID:      accountID,
		Mode:           sess.Mode,
		AuthURL:        sess.AuthURL,
		RedirectURL:    sess.RedirectURL,
		State:          sess.State,
		FallbackReason: sess.FallbackReason,
	}, nil
}

func (s *Server) finalizeOAuth(p *pendingOAuth, res rcloneadapter.OAuthResult) (state.Account, error) {
	p.once.Do(func() {
		defer close(p.done)
		defer p.clearSecrets()

		secrets := append(p.getSecrets(), secretsFromCredentials(res.Credentials)...)

		if p.removed.Load() {
			if err := s.vault.Delete(p.credKey); err != nil && !errors.Is(err, credentials.ErrNotFound) {
				s.logger.Warn("delete orphan oauth credentials failed", "error", redactMessage(err.Error(), secrets...))
			}
			p.finalErr = rpcError(ipc.CodeNotFound, "account was removed", secrets...)
			s.recordOAuthComplete(p, state.Account{}, p.finalErr)
			return
		}

		if res.Err != nil {
			p.finalErr = toRPCError(res.Err, secrets...)
			s.recordOAuthComplete(p, state.Account{}, p.finalErr)
			return
		}

		dbCtx := s.ctx
		if dbCtx.Err() != nil {
			if !p.isReauth {
				_ = s.vault.Delete(p.credKey)
			}
			p.finalErr = dbCtx.Err()
			s.recordOAuthComplete(p, state.Account{}, p.finalErr)
			return
		}

		var saved state.Account
		var err error
		if p.isReauth {
			saved, err = s.store.UpdateAccount(dbCtx, state.Account{
				ID:            p.accountID,
				Provider:      p.provider,
				DisplayName:   p.displayName,
				CredentialKey: p.credKey,
				Status:        "active",
			})
			if errors.Is(err, state.ErrNotFound) {
				_ = s.vault.Delete(p.credKey)
			}
		} else {
			saved, err = s.store.CreateAccount(dbCtx, state.Account{
				ID:            p.accountID,
				Provider:      p.provider,
				DisplayName:   p.displayName,
				CredentialKey: p.credKey,
				Status:        "active",
			})
			if err != nil {
				if _, getErr := s.store.GetAccount(dbCtx, p.accountID); errors.Is(getErr, state.ErrNotFound) {
					_ = s.vault.Delete(p.credKey)
				}
			}
		}
		if err != nil {
			p.finalErr = toRPCError(err, secrets...)
			s.recordOAuthComplete(p, state.Account{}, p.finalErr)
			return
		}

		p.finalAcct = saved
		s.invalidateAccount(saved.ID)
		if p.isReauth && s.ctx.Err() == nil && !p.removed.Load() {
			if reloadErr := s.reloadAccountMappings(s.ctx, saved.ID); reloadErr != nil {
				s.logger.Warn("reload mappings after oauth reauth failed", "account_id", saved.ID, "error", redactMessage(reloadErr.Error(), secrets...))
			}
		}
		accountName := saved.DisplayName
		if accountName == "" {
			accountName = saved.ID
		}
		activityKind := "account_connected"
		activityMsg := fmt.Sprintf("Connected %s account %s", saved.Provider, accountName)
		if p.isReauth {
			activityKind = "account_reauthed"
			activityMsg = fmt.Sprintf("Reauthorized %s account %s", saved.Provider, accountName)
		}
		if savedEv, evErr := s.store.AppendActivity(dbCtx, state.ActivityEvent{
			MappingID: "",
			RelPath:   "",
			Kind:      activityKind,
			Message:   activityMsg,
			CreatedAt: time.Now().UTC(),
		}); evErr == nil && s.bus != nil {
			s.bus.PublishActivity(savedEv)
		}
		s.recordOAuthComplete(p, saved, nil)
	})

	<-p.done
	return p.finalAcct, p.finalErr
}

func (s *Server) lookupOAuthSession(sessionID string) (*pendingOAuth, *completedOAuthRecord, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if p, ok := s.oauthSessions[sessionID]; ok {
		return p, nil, true
	}
	for i := len(s.completedOAuth) - 1; i >= 0; i-- {
		if s.completedOAuth[i].sessionID == sessionID {
			rec := s.completedOAuth[i]
			return nil, &rec, true
		}
	}
	return nil, nil, false
}

func (s *Server) detachOAuthSessionsForAccount(accountID string) []*pendingOAuth {
	s.mu.Lock()
	defer s.mu.Unlock()
	var detached []*pendingOAuth
	for id, p := range s.oauthSessions {
		if p.accountID == accountID {
			p.removed.Store(true)
			delete(s.oauthSessions, id)
			detached = append(detached, p)
		}
	}
	kept := s.completedOAuth[:0]
	for _, rec := range s.completedOAuth {
		if rec.accountID == accountID {
			continue
		}
		kept = append(kept, rec)
	}
	clear(s.completedOAuth[len(kept):])
	s.completedOAuth = kept
	return detached
}

func (s *Server) reserveAccountID(accountID string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.reservedAccountIDs[accountID]; exists {
		return false
	}
	for _, p := range s.oauthSessions {
		if p.accountID == accountID {
			return false
		}
	}
	s.reservedAccountIDs[accountID] = struct{}{}
	return true
}

func (s *Server) releaseAccountID(accountID string) {
	s.mu.Lock()
	delete(s.reservedAccountIDs, accountID)
	s.mu.Unlock()
}

func (s *Server) recordOAuthComplete(p *pendingOAuth, acct state.Account, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.oauthSessions, p.sessionID)
	if !p.isReauth {
		delete(s.reservedAccountIDs, p.accountID)
	}
	if s.closed || p.removed.Load() {
		return
	}
	rec := completedOAuthRecord{sessionID: p.sessionID, accountID: p.accountID, acct: acct, err: err}
	if len(s.completedOAuth) >= maxCompletedOAuth {
		copy(s.completedOAuth, s.completedOAuth[1:])
		s.completedOAuth[len(s.completedOAuth)-1] = rec
		return
	}
	s.completedOAuth = append(s.completedOAuth, rec)
}

func (s *Server) reloadAccountMappings(ctx context.Context, accountID string) error {
	mappings, err := s.store.ListMappings(ctx)
	if err != nil {
		return err
	}
	var errs []error
	for _, m := range mappings {
		if m.AccountID == accountID {
			if err := s.coord.ReloadMapping(ctx, m.ID); err != nil {
				errs = append(errs, err)
			}
		}
	}
	return errors.Join(errs...)
}

func validateWebDAVURL(raw string) (*url.URL, error) {
	if raw == "" {
		return nil, errors.New("webdav url is required")
	}
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, errors.New("webdav url must be a valid http or https URL")
	}
	return u, nil
}

func isOAuthValidationErr(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "authorization code is required") ||
		strings.Contains(msg, "invalid callback") ||
		strings.Contains(msg, "oauth state mismatch") ||
		strings.Contains(msg, "oauth error") ||
		strings.Contains(msg, "missing authorization code")
}

func firstNonEmpty(a, b string) string {
	if a != "" {
		return a
	}
	return b
}
