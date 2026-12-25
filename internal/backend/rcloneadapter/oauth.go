package rcloneadapter

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"insync-alt/internal/backend/credentials"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/config/configmap"
	"github.com/rclone/rclone/lib/oauthutil"
	"golang.org/x/oauth2"
)

// DefaultOAuthListenAddr is the standard loopback callback address used by rclone OAuth apps.
const (
	DefaultOAuthListenAddr    = "127.0.0.1:53682"
	defaultOAuthSessionTimeout = 10 * time.Minute
)

// StartOAuthRequest describes the parameters needed to initiate an OAuth2 authorization flow.
type StartOAuthRequest struct {
	AccountKey   string
	Provider     string
	ClientID     string
	ClientSecret string
	AuthURL      string
	TokenURL     string
	Region       string
	Tenant       string
	ListenAddr   string
	Headless     bool
	Proxy        ProxyConfig
}

// OAuthResult carries the terminal outcome of an OAuth2 authorization session.
type OAuthResult struct {
	Credentials credentials.Credentials
	Err         error
}

// OAuthSession represents an active loopback or manual OAuth2 authorization session.
type OAuthSession struct {
	SessionID      string
	Mode           string
	AuthURL        string
	RedirectURL    string
	State          string
	FallbackReason string
	ResultCh       <-chan OAuthResult
}

// CompleteOAuthRequest supplies the authorization code or pasted callback URL for a session.
type CompleteOAuthRequest struct {
	SessionID         string
	CodeOrCallbackURL string
}

// OAuthService coordinates loopback and manual OAuth2 authorization flows using rclone's
// embedded backend OAuth configurations without touching rclone.conf.
type OAuthService struct {
	creds          credentials.CredentialStore
	mu             sync.Mutex
	sessions       map[string]*oauthSessionState
	sessionTimeout time.Duration
}

type oauthSessionState struct {
	id           string
	req          StartOAuthRequest
	oauth2Conf   *oauth2.Config
	state        string
	pkceVerifier string
	resultCh     chan OAuthResult
	ctx          context.Context
	cancel       context.CancelFunc
	server       *http.Server
	listener     net.Listener
	finishOnce   sync.Once
}

func (sess *oauthSessionState) finish(res OAuthResult) {
	sess.finishWith(res, false)
}

func (sess *oauthSessionState) finishGraceful(res OAuthResult) {
	sess.finishWith(res, true)
}

func (sess *oauthSessionState) finishWith(res OAuthResult, graceful bool) {
	sess.finishOnce.Do(func() {
		sess.cancel()
		if sess.listener != nil {
			_ = sess.listener.Close()
		}
		if sess.server != nil {
			if graceful {
				srv := sess.server
				go func() {
					shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					defer cancel()
					if err := srv.Shutdown(shutdownCtx); err != nil {
						_ = srv.Close()
					}
				}()
			} else {
				_ = sess.server.Close()
			}
		}
		sess.resultCh <- res
		close(sess.resultCh)
	})
}

type optionsDefaultGetter struct {
	options fs.Options
}

func (g optionsDefaultGetter) Get(key string) (string, bool) {
	opt := g.options.Get(key)
	if opt == nil {
		return "", false
	}
	return opt.String(), true
}

// NewOAuthService returns an OAuthService that persists exchanged credentials to creds.
func NewOAuthService(creds credentials.CredentialStore) *OAuthService {
	return &OAuthService{
		creds:          creds,
		sessions:       make(map[string]*oauthSessionState),
		sessionTimeout: defaultOAuthSessionTimeout,
	}
}

// SetSessionTimeout overrides the automatic expiration timeout applied to new OAuth sessions.
func (s *OAuthService) SetSessionTimeout(d time.Duration) {
	s.mu.Lock()
	s.sessionTimeout = d
	s.mu.Unlock()
}

// StartOAuth resolves the provider's OAuth2 configuration from rclone's driver registry and
// starts either a loopback callback server or a manual code-entry session.
func (s *OAuthService) StartOAuth(ctx context.Context, req StartOAuthRequest) (*OAuthSession, error) {
	normProxy, err := NormalizeProxyConfig(req.Proxy)
	if err != nil {
		return nil, err
	}
	req.Proxy = normProxy

	opts, err := resolveOAuthConfig(ctx, req)
	if err != nil {
		return nil, err
	}
	return s.startOAuthWithConfig(ctx, req, opts)
}

func (s *OAuthService) startOAuthWithConfig(ctx context.Context, req StartOAuthRequest, opts *oauthutil.Options) (*OAuthSession, error) {
	if s.creds == nil {
		return nil, errors.New("rcloneadapter: credential store is required")
	}
	if strings.TrimSpace(req.AccountKey) == "" {
		return nil, errors.New("rcloneadapter: account key is required")
	}

	optsCopy, err := cloneOAuthOptions(opts)
	if err != nil {
		return nil, err
	}
	oauthCfg := optsCopy.OAuth2Config

	listenAddr := strings.TrimSpace(req.ListenAddr)
	if listenAddr == "" {
		listenAddr = DefaultOAuthListenAddr
	}

	mode := "manual"
	fallbackReason := ""
	var ln net.Listener
	if !req.Headless {
		ln, err = net.Listen("tcp", listenAddr)
		if err != nil {
			fallbackReason = err.Error()
		} else {
			mode = "loopback"
		}
	}

	var redirectURL string
	if ln != nil && listenAddr != DefaultOAuthListenAddr {
		redirectURL = "http://" + ln.Addr().String() + "/"
	} else if oauthCfg.RedirectURL != "" && oauthCfg.RedirectURL != oauthutil.TitleBarRedirectURL {
		redirectURL = oauthCfg.RedirectURL
	} else {
		redirectURL = "http://" + DefaultOAuthListenAddr + "/"
	}
	oauthCfg.RedirectURL = redirectURL

	sessionID, err := randomBase64URL(16)
	if err != nil {
		if ln != nil {
			_ = ln.Close()
		}
		return nil, err
	}
	state, err := randomBase64URL(32)
	if err != nil {
		if ln != nil {
			_ = ln.Close()
		}
		return nil, err
	}

	authOpts := slices.Clone(optsCopy.OAuth2Opts)
	if !optsCopy.NoOffline {
		authOpts = append(authOpts, oauth2.AccessTypeOffline)
	}
	var pkceVerifier string
	if oauthCfg.UsePKCE {
		pkceVerifier = oauth2.GenerateVerifier()
		authOpts = append(authOpts, oauth2.S256ChallengeOption(pkceVerifier))
	}

	oauth2Conf := oauthCfg.MakeOauth2Config()
	authURL := oauth2Conf.AuthCodeURL(state, authOpts...)

	s.mu.Lock()
	timeout := s.sessionTimeout
	s.mu.Unlock()

	var sessionCtx context.Context
	var cancel context.CancelFunc
	if timeout > 0 {
		sessionCtx, cancel = context.WithTimeout(ctx, timeout)
	} else {
		sessionCtx, cancel = context.WithCancel(ctx)
	}
	sess := &oauthSessionState{
		id:           sessionID,
		req:          req,
		oauth2Conf:   oauth2Conf,
		state:        state,
		pkceVerifier: pkceVerifier,
		resultCh:     make(chan OAuthResult, 1),
		ctx:          sessionCtx,
		cancel:       cancel,
		listener:     ln,
	}

	if ln != nil {
		mux := http.NewServeMux()
		mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
			s.handleLoopbackCallback(sess, w, r)
		})
		srv := &http.Server{
			Handler:           mux,
			ReadHeaderTimeout: 10 * time.Second,
		}
		srv.SetKeepAlivesEnabled(false)
		sess.server = srv
	}

	s.mu.Lock()
	s.sessions[sessionID] = sess
	s.mu.Unlock()

	if sess.server != nil {
		go func() {
			_ = sess.server.Serve(ln)
		}()
	}

	go func() {
		<-sessionCtx.Done()
		if claimed, ok := s.claimSession(sessionID); ok {
			claimed.finish(OAuthResult{Err: sessionCtx.Err()})
		}
	}()

	return &OAuthSession{
		SessionID:      sessionID,
		Mode:           mode,
		AuthURL:        authURL,
		RedirectURL:    redirectURL,
		State:          state,
		FallbackReason: fallbackReason,
		ResultCh:       sess.resultCh,
	}, nil
}

// CompleteOAuth finishes an active session using either a raw authorization code or a full
// callback URL/query string containing code and optional state parameters.
func (s *OAuthService) CompleteOAuth(ctx context.Context, req CompleteOAuthRequest) (credentials.Credentials, error) {
	s.mu.Lock()
	sess, ok := s.sessions[req.SessionID]
	if !ok {
		s.mu.Unlock()
		return credentials.Credentials{}, fmt.Errorf("rcloneadapter: oauth session %q not found or already closed", req.SessionID)
	}
	expectedState := sess.state
	s.mu.Unlock()

	code, err := parseCodeOrCallbackURL(req.CodeOrCallbackURL, expectedState)
	if err != nil {
		return credentials.Credentials{}, err
	}

	claimed, ok := s.claimSession(req.SessionID)
	if !ok {
		return credentials.Credentials{}, fmt.Errorf("rcloneadapter: oauth session %q not found or already closed", req.SessionID)
	}

	creds, err := s.exchangeAndSave(ctx, claimed, code)
	claimed.finish(OAuthResult{Credentials: creds, Err: err})
	return creds, err
}

// CancelOAuth cancels an active session and releases any bound loopback listener.
func (s *OAuthService) CancelOAuth(sessionID string) error {
	claimed, ok := s.claimSession(sessionID)
	if !ok {
		return fmt.Errorf("rcloneadapter: oauth session %q not found or already closed", sessionID)
	}
	claimed.finish(OAuthResult{Err: fmt.Errorf("rcloneadapter: oauth session cancelled: %w", context.Canceled)})
	return nil
}

func (s *OAuthService) handleLoopbackCallback(sess *oauthSessionState, w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" {
		http.NotFound(w, r)
		return
	}
	if err := r.ParseForm(); err != nil {
		writePlainResponse(w, http.StatusBadRequest, "Invalid callback parameters.")
		return
	}
	if !r.Form.Has("state") || subtle.ConstantTimeCompare([]byte(r.Form.Get("state")), []byte(sess.state)) != 1 {
		writePlainResponse(w, http.StatusBadRequest, "OAuth state mismatch. Please retry authorization.")
		return
	}
	if oauthErr := r.Form.Get("error"); oauthErr != "" {
		claimed, ok := s.claimSession(sess.id)
		if !ok {
			writePlainResponse(w, http.StatusConflict, "Authorization session already completed or cancelled.")
			return
		}
		err := formatOAuthError(oauthErr, r.Form.Get("error_description"))
		writePlainResponse(w, http.StatusBadRequest, "OAuth authorization failed. You may close this window.")
		claimed.finishGraceful(OAuthResult{Err: err})
		return
	}

	code := strings.TrimSpace(r.Form.Get("code"))
	if code == "" {
		writePlainResponse(w, http.StatusBadRequest, "Missing authorization code.")
		return
	}

	claimed, ok := s.claimSession(sess.id)
	if !ok {
		writePlainResponse(w, http.StatusConflict, "Authorization session already completed or cancelled.")
		return
	}

	creds, err := s.exchangeAndSave(claimed.ctx, claimed, code)
	if err != nil {
		writePlainResponse(w, http.StatusInternalServerError, "Token exchange failed. Please return to the application.")
		claimed.finishGraceful(OAuthResult{Err: err})
		return
	}

	writePlainResponse(w, http.StatusOK, "Authorization complete. You may close this window.")
	claimed.finishGraceful(OAuthResult{Credentials: creds})
}

func (s *OAuthService) exchangeAndSave(ctx context.Context, sess *oauthSessionState, code string) (credentials.Credentials, error) {
	var exchangeOpts []oauth2.AuthCodeOption
	if sess.pkceVerifier != "" {
		exchangeOpts = append(exchangeOpts, oauth2.VerifierOption(sess.pkceVerifier))
	}

	httpClient, err := NewProxyHTTPClient(sess.req.Proxy)
	if err != nil {
		return credentials.Credentials{}, err
	}
	exchangeCtx := context.WithValue(ctx, oauth2.HTTPClient, httpClient)

	tok, err := sess.oauth2Conf.Exchange(exchangeCtx, code, exchangeOpts...)
	if err != nil {
		return credentials.Credentials{}, fmt.Errorf("rcloneadapter: oauth token exchange failed: %w", err)
	}
	tokJSON, err := json.Marshal(tok)
	if err != nil {
		return credentials.Credentials{}, fmt.Errorf("rcloneadapter: marshal oauth token: %w", err)
	}

	creds := credentials.Credentials{
		TokenJSON:     string(tokJSON),
		ClientID:      sess.req.ClientID,
		ClientSecret:  sess.req.ClientSecret,
		AuthURL:       sess.req.AuthURL,
		TokenURL:      sess.req.TokenURL,
		Region:        sess.req.Region,
		Tenant:        sess.req.Tenant,
		ProxyMode:     sess.req.Proxy.Mode,
		ProxyAddress:  sess.req.Proxy.Address,
		ProxyUsername: sess.req.Proxy.Username,
		ProxyPassword: sess.req.Proxy.Password,
	}
	if prev, err := s.creds.Get(sess.req.AccountKey); err == nil {
		creds.DriveID = prev.DriveID
		creds.DriveType = prev.DriveType
	}
	if err := s.creds.Set(sess.req.AccountKey, creds); err != nil {
		return credentials.Credentials{}, fmt.Errorf("rcloneadapter: save oauth credentials: %w", err)
	}
	return creds, nil
}

func (s *OAuthService) claimSession(sessionID string) (*oauthSessionState, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sess, ok := s.sessions[sessionID]
	if !ok {
		return nil, false
	}
	delete(s.sessions, sessionID)
	return sess, true
}

func resolveOAuthConfig(ctx context.Context, req StartOAuthRequest) (*oauthutil.Options, error) {
	rcloneName, err := NormalizeProvider(req.Provider)
	if err != nil {
		return nil, err
	}

	var initialState string
	switch rcloneName {
	case "drive":
		initialState = "oauth"
	case "onedrive", "dropbox":
		initialState = ""
	default:
		return nil, fmt.Errorf("rcloneadapter: provider %q does not support OAuth2", req.Provider)
	}

	ri, err := fs.Find(rcloneName)
	if err != nil {
		return nil, fmt.Errorf("rcloneadapter: find driver %q: %w", rcloneName, err)
	}
	if ri.Config == nil {
		return nil, fmt.Errorf("rcloneadapter: driver %q has no config handler", rcloneName)
	}

	values := make(map[string]string)
	setOAuthValues(values, credentials.Credentials{
		ClientID:     req.ClientID,
		ClientSecret: req.ClientSecret,
		AuthURL:      req.AuthURL,
		TokenURL:     req.TokenURL,
	})
	if rcloneName == "onedrive" {
		setIfNonEmpty(values, "region", req.Region)
		setIfNonEmpty(values, "tenant", req.Tenant)
	}

	memMap := NewMemoryConfigMap(values, nil)
	cfgMap := configmap.New()
	cfgMap.AddSetter(memMap)
	cfgMap.AddGetter(memMap, configmap.PriorityConfig)
	cfgMap.AddGetter(optionsDefaultGetter{options: ri.Options}, configmap.PriorityDefault)

	out, err := ri.Config(ctx, rcloneName, cfgMap, fs.ConfigIn{State: initialState})
	if err != nil {
		return nil, fmt.Errorf("rcloneadapter: resolve oauth config for %q: %w", rcloneName, err)
	}
	if out == nil || out.OAuth == nil {
		return nil, fmt.Errorf("rcloneadapter: driver %q did not return OAuth options", rcloneName)
	}
	opts, ok := out.OAuth.(*oauthutil.Options)
	if !ok || opts == nil || opts.OAuth2Config == nil {
		return nil, fmt.Errorf("rcloneadapter: driver %q returned unexpected OAuth options type %T", rcloneName, out.OAuth)
	}

	optsCopy, err := cloneOAuthOptions(opts)
	if err != nil {
		return nil, err
	}
	overridden, _ := oauthutil.OverrideCredentials(rcloneName, memMap, optsCopy.OAuth2Config)
	overridden.Scopes = slices.Clone(overridden.Scopes)
	optsCopy.OAuth2Config = overridden
	return optsCopy, nil
}

func cloneOAuthOptions(opts *oauthutil.Options) (*oauthutil.Options, error) {
	if opts == nil || opts.OAuth2Config == nil {
		return nil, errors.New("rcloneadapter: oauth options and config must not be nil")
	}
	cfgCopy := *opts.OAuth2Config
	cfgCopy.Scopes = slices.Clone(cfgCopy.Scopes)
	if cfgCopy.EndpointParams != nil {
		paramsCopy := make(url.Values, len(cfgCopy.EndpointParams))
		for k, v := range cfgCopy.EndpointParams {
			paramsCopy[k] = slices.Clone(v)
		}
		cfgCopy.EndpointParams = paramsCopy
	}

	optsCopy := *opts
	optsCopy.OAuth2Config = &cfgCopy
	optsCopy.OAuth2Opts = slices.Clone(opts.OAuth2Opts)
	return &optsCopy, nil
}

func parseCodeOrCallbackURL(input, expectedState string) (string, error) {
	raw := strings.TrimSpace(input)
	if raw == "" {
		return "", errors.New("rcloneadapter: authorization code is required")
	}

	var query url.Values
	switch {
	case strings.HasPrefix(raw, "http://") || strings.HasPrefix(raw, "https://"):
		u, err := url.Parse(raw)
		if err != nil {
			return "", errors.New("rcloneadapter: invalid callback URL")
		}
		query = u.Query()
	case strings.Contains(raw, "code=") || strings.Contains(raw, "error="):
		var err error
		query, err = url.ParseQuery(strings.TrimPrefix(raw, "?"))
		if err != nil {
			return "", errors.New("rcloneadapter: invalid callback query string")
		}
	default:
		return raw, nil
	}

	if query.Has("state") && subtle.ConstantTimeCompare([]byte(query.Get("state")), []byte(expectedState)) != 1 {
		return "", errors.New("rcloneadapter: oauth state mismatch")
	}
	if oauthErr := query.Get("error"); oauthErr != "" {
		return "", formatOAuthError(oauthErr, query.Get("error_description"))
	}
	code := strings.TrimSpace(query.Get("code"))
	if code == "" {
		return "", errors.New("rcloneadapter: callback URL missing authorization code")
	}
	return code, nil
}

func formatOAuthError(code, description string) error {
	if description != "" {
		return fmt.Errorf("rcloneadapter: oauth error %q: %s", code, description)
	}
	return fmt.Errorf("rcloneadapter: oauth error %q", code)
}

func writePlainResponse(w http.ResponseWriter, status int, body string) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	w.Header().Set("Connection", "close")
	w.WriteHeader(status)
	_, _ = w.Write([]byte(body))
}

func randomBase64URL(n int) (string, error) {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("rcloneadapter: generate random bytes: %w", err)
	}
	return base64.RawURLEncoding.EncodeToString(b), nil
}
