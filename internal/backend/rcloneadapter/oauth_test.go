package rcloneadapter

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"insync-alt/internal/backend/credentials"

	"github.com/rclone/rclone/lib/oauthutil"
	"golang.org/x/oauth2"
)

func openTestVault(t *testing.T) (*credentials.Vault, string, string) {
	t.Helper()
	cfgRoot := t.TempDir()
	rcloneConfPath := filepath.Join(cfgRoot, "rclone.conf")
	t.Setenv("HOME", cfgRoot)
	t.Setenv("XDG_CONFIG_HOME", cfgRoot)
	t.Setenv("RCLONE_CONFIG", rcloneConfPath)

	rawKey := bytes.Repeat([]byte{0x5a}, 32)
	t.Setenv("INSYNC_ALT_MASTER_KEY", base64.StdEncoding.EncodeToString(rawKey))
	keyProvider := credentials.NewEnvKeyProvider("INSYNC_ALT_MASTER_KEY", nil)
	vaultPath := filepath.Join(cfgRoot, "credentials.enc")
	vault, err := credentials.OpenVault(vaultPath, keyProvider)
	if err != nil {
		t.Fatalf("OpenVault failed: %v", err)
	}
	return vault, vaultPath, rcloneConfPath
}

func assertNoRcloneConf(t *testing.T, rcloneConfPath string) {
	t.Helper()
	if _, err := os.Stat(rcloneConfPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("rclone.conf should not exist at %q, stat err: %v", rcloneConfPath, err)
	}
}

func TestOAuthService_ExtractsRcloneEmbeddedDefaults(t *testing.T) {
	_, _, rcloneConfPath := openTestVault(t)
	ctx := context.Background()

	defaults := make(map[string]*oauthutil.Config)
	for _, provider := range []string{"gdrive", "onedrive", "dropbox"} {
		t.Run(provider, func(t *testing.T) {
			opts, err := resolveOAuthConfig(ctx, StartOAuthRequest{Provider: provider})
			if err != nil {
				t.Fatalf("resolveOAuthConfig(%q) failed: %v", provider, err)
			}
			if opts == nil || opts.OAuth2Config == nil {
				t.Fatalf("resolveOAuthConfig(%q) returned nil OAuth2Config", provider)
			}
			cfg := opts.OAuth2Config
			if cfg.ClientID == "" {
				t.Fatalf("%s: expected non-empty embedded ClientID", provider)
			}
			if cfg.AuthURL == "" {
				t.Fatalf("%s: expected non-empty embedded AuthURL", provider)
			}
			if cfg.TokenURL == "" {
				t.Fatalf("%s: expected non-empty embedded TokenURL", provider)
			}
			if len(cfg.Scopes) == 0 {
				t.Fatalf("%s: expected non-empty embedded Scopes", provider)
			}
			defaults[provider] = &oauthutil.Config{
				ClientID:     cfg.ClientID,
				ClientSecret: cfg.ClientSecret,
				AuthURL:      cfg.AuthURL,
				TokenURL:     cfg.TokenURL,
			}

			// Verify BYOCID overrides embedded values without mutating rclone globals.
			overrideOpts, err := resolveOAuthConfig(ctx, StartOAuthRequest{
				Provider:     provider,
				ClientID:     "custom-client-id-" + provider,
				ClientSecret: "custom-client-secret-" + provider,
				AuthURL:      "https://auth.custom.example/" + provider,
				TokenURL:     "https://token.custom.example/" + provider,
			})
			if err != nil {
				t.Fatalf("resolveOAuthConfig(%q override) failed: %v", provider, err)
			}
			ov := overrideOpts.OAuth2Config
			if ov.ClientID != "custom-client-id-"+provider {
				t.Fatalf("%s override ClientID = %q", provider, ov.ClientID)
			}
			if ov.ClientSecret != "custom-client-secret-"+provider {
				t.Fatalf("%s override ClientSecret = %q", provider, ov.ClientSecret)
			}
			if ov.AuthURL != "https://auth.custom.example/"+provider {
				t.Fatalf("%s override AuthURL = %q", provider, ov.AuthURL)
			}
			if ov.TokenURL != "https://token.custom.example/"+provider {
				t.Fatalf("%s override TokenURL = %q", provider, ov.TokenURL)
			}

			// Mutate returned config to verify rclone globals remain untouched.
			ov.RedirectURL = "https://mutated.example/callback"
			ov.Scopes[0] = "mutated.scope"

			afterOpts, err := resolveOAuthConfig(ctx, StartOAuthRequest{Provider: provider})
			if err != nil {
				t.Fatalf("resolveOAuthConfig(%q after override) failed: %v", provider, err)
			}
			after := afterOpts.OAuth2Config
			if after.ClientID != defaults[provider].ClientID ||
				after.ClientSecret != defaults[provider].ClientSecret ||
				after.AuthURL != defaults[provider].AuthURL ||
				after.TokenURL != defaults[provider].TokenURL {
				t.Fatalf("%s rclone global oauth config was mutated: got %+v, want %+v", provider, after, defaults[provider])
			}
			if after.Scopes[0] == "mutated.scope" {
				t.Fatalf("%s rclone global scopes slice was mutated", provider)
			}
		})
	}

	t.Run("onedrive respects region and tenant", func(t *testing.T) {
		opts, err := resolveOAuthConfig(ctx, StartOAuthRequest{
			Provider: "onedrive",
			Region:   "us",
			Tenant:   "contoso-tenant",
		})
		if err != nil {
			t.Fatalf("resolveOAuthConfig(onedrive us) failed: %v", err)
		}
		if !strings.Contains(opts.OAuth2Config.AuthURL, "login.microsoftonline.us/contoso-tenant/") {
			t.Fatalf("unexpected OneDrive US tenant AuthURL: %q", opts.OAuth2Config.AuthURL)
		}
		if !strings.Contains(opts.OAuth2Config.TokenURL, "login.microsoftonline.us/contoso-tenant/") {
			t.Fatalf("unexpected OneDrive US tenant TokenURL: %q", opts.OAuth2Config.TokenURL)
		}
	})

	t.Run("preserves provider redirect urls for default listen addr", func(t *testing.T) {
		vault, _, _ := openTestVault(t)
		svc := NewOAuthService(vault)
		wantRedirects := map[string]string{
			"gdrive":   "http://127.0.0.1:53682/",
			"drive":    "http://127.0.0.1:53682/",
			"onedrive": oauthutil.RedirectLocalhostURL,
			"dropbox":  oauthutil.RedirectLocalhostURL,
		}
		for _, provider := range []string{"gdrive", "drive", "onedrive", "dropbox"} {
			want := wantRedirects[provider]
			sess, err := svc.StartOAuth(ctx, StartOAuthRequest{
				AccountKey: "acct-redir-" + provider,
				Provider:   provider,
				Headless:   true,
			})
			if err != nil {
				t.Fatalf("StartOAuth(%q) failed: %v", provider, err)
			}
			t.Cleanup(func() { _ = svc.CancelOAuth(sess.SessionID) })
			if sess.RedirectURL != want {
				t.Fatalf("%s RedirectURL = %q, want %q", provider, sess.RedirectURL, want)
			}
			parsed, err := url.Parse(sess.AuthURL)
			if err != nil {
				t.Fatalf("%s parse AuthURL: %v", provider, err)
			}
			if got := parsed.Query().Get("redirect_uri"); got != want {
				t.Fatalf("%s AuthURL redirect_uri = %q, want %q", provider, got, want)
			}
		}

		// TitleBarRedirectURL or empty falls back to DefaultOAuthListenAddr.
		for _, tc := range []struct {
			name     string
			redirect string
		}{
			{name: "empty", redirect: ""},
			{name: "titlebar", redirect: oauthutil.TitleBarRedirectURL},
		} {
			sess, err := svc.startOAuthWithConfig(ctx, StartOAuthRequest{
				AccountKey: "acct-redir-fallback-" + tc.name,
				Provider:   "gdrive",
				Headless:   true,
			}, &oauthutil.Options{
				OAuth2Config: &oauthutil.Config{
					ClientID:    "cid",
					AuthURL:     "https://auth.example.test/auth",
					TokenURL:    "https://token.example.test/token",
					RedirectURL: tc.redirect,
				},
			})
			if err != nil {
				t.Fatalf("startOAuthWithConfig(%s) failed: %v", tc.name, err)
			}
			t.Cleanup(func() { _ = svc.CancelOAuth(sess.SessionID) })
			want := "http://" + DefaultOAuthListenAddr + "/"
			if sess.RedirectURL != want {
				t.Fatalf("%s fallback RedirectURL = %q, want %q", tc.name, sess.RedirectURL, want)
			}
		}
	})

	t.Run("rejects webdav", func(t *testing.T) {
		if _, err := resolveOAuthConfig(ctx, StartOAuthRequest{Provider: "webdav"}); err == nil {
			t.Fatalf("expected error for non-OAuth provider webdav")
		}
	})

	assertNoRcloneConf(t, rcloneConfPath)
}

func TestOAuthService_LoopbackFlow(t *testing.T) {
	vault, vaultPath, rcloneConfPath := openTestVault(t)
	svc := NewOAuthService(vault)

	var gotCode, gotRedirectURI, gotClientID, gotClientSecret atomic.Value
	tokenSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseForm(); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		gotCode.Store(r.FormValue("code"))
		gotRedirectURI.Store(r.FormValue("redirect_uri"))
		if cid, csec, ok := r.BasicAuth(); ok {
			gotClientID.Store(cid)
			gotClientSecret.Store(csec)
		} else {
			gotClientID.Store(r.FormValue("client_id"))
			gotClientSecret.Store(r.FormValue("client_secret"))
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"access_token":  "loopback-access-token",
			"refresh_token": "loopback-refresh-token",
			"token_type":    "Bearer",
			"expires_in":    3600,
		})
	}))
	defer tokenSrv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	req := StartOAuthRequest{
		AccountKey:   "acct-gdrive-loopback",
		Provider:     "gdrive",
		ClientID:     "byo-cid",
		ClientSecret: "byo-csec-secret",
		AuthURL:      tokenSrv.URL + "/auth",
		TokenURL:     tokenSrv.URL + "/token",
		ListenAddr:   "127.0.0.1:0",
	}
	session, err := svc.StartOAuth(ctx, req)
	if err != nil {
		t.Fatalf("StartOAuth failed: %v", err)
	}
	if session.Mode != "loopback" {
		t.Fatalf("session.Mode = %q, want %q", session.Mode, "loopback")
	}
	if session.SessionID == "" || session.State == "" || session.AuthURL == "" {
		t.Fatalf("unexpected empty session fields: %+v", session)
	}
	if session.RedirectURL == "http://"+DefaultOAuthListenAddr+"/" || !strings.HasPrefix(session.RedirectURL, "http://127.0.0.1:") {
		t.Fatalf("expected ephemeral bound RedirectURL, got %q", session.RedirectURL)
	}

	// Bad state and explicit empty state must return HTTP 400 and must NOT finish the session.
	for _, query := range []string{"?code=bad-code&state=wrong-state", "?code=abc&state="} {
		badResp, err := http.Get(session.RedirectURL + query)
		if err != nil {
			t.Fatalf("GET bad callback %q failed: %v", query, err)
		}
		badBody, err := io.ReadAll(badResp.Body)
		_ = badResp.Body.Close()
		if err != nil {
			t.Fatalf("read bad callback body failed: %v", err)
		}
		if len(badBody) == 0 || badResp.ContentLength != int64(len(badBody)) {
			t.Fatalf("bad callback %q body/Content-Length mismatch: len=%d ContentLength=%d", query, len(badBody), badResp.ContentLength)
		}
		if badResp.StatusCode != http.StatusBadRequest {
			t.Fatalf("bad state %q status = %d, want 400", query, badResp.StatusCode)
		}
		select {
		case res, ok := <-session.ResultCh:
			t.Fatalf("session unexpectedly finished on bad state %q: res=%+v ok=%v", query, res, ok)
		case <-time.After(50 * time.Millisecond):
		}
	}

	// Matching state + code=abc must succeed with HTTP 200 and persist credentials.
	cbURL := session.RedirectURL + "?code=abc&state=" + url.QueryEscape(session.State)
	okResp, err := http.Get(cbURL)
	if err != nil {
		t.Fatalf("GET valid callback failed: %v", err)
	}
	okBody, err := io.ReadAll(okResp.Body)
	_ = okResp.Body.Close()
	if err != nil {
		t.Fatalf("read valid callback body failed: %v", err)
	}
	if len(okBody) == 0 || okResp.ContentLength != int64(len(okBody)) {
		t.Fatalf("valid callback body/Content-Length mismatch: len=%d ContentLength=%d", len(okBody), okResp.ContentLength)
	}
	if okResp.StatusCode != http.StatusOK {
		t.Fatalf("valid callback status = %d, want 200", okResp.StatusCode)
	}

	select {
	case res := <-session.ResultCh:
		if res.Err != nil {
			t.Fatalf("ResultCh returned error: %v", res.Err)
		}
		if res.Credentials.ClientID != req.ClientID || res.Credentials.ClientSecret != req.ClientSecret {
			t.Fatalf("ResultCh credentials missing BYOCID: %+v", res.Credentials)
		}
	case <-ctx.Done():
		t.Fatalf("timed out waiting for ResultCh: %v", ctx.Err())
	}

	if code, _ := gotCode.Load().(string); code != "abc" {
		t.Fatalf("token exchange code = %q, want %q", code, "abc")
	}
	if redir, _ := gotRedirectURI.Load().(string); redir != session.RedirectURL {
		t.Fatalf("token exchange redirect_uri = %q, want %q", redir, session.RedirectURL)
	}
	if cid, _ := gotClientID.Load().(string); cid != req.ClientID {
		t.Fatalf("token exchange client_id = %q, want %q", cid, req.ClientID)
	}
	if csec, _ := gotClientSecret.Load().(string); csec != req.ClientSecret {
		t.Fatalf("token exchange client_secret = %q, want %q", csec, req.ClientSecret)
	}

	saved, err := vault.Get(req.AccountKey)
	if err != nil {
		t.Fatalf("vault.Get failed: %v", err)
	}
	if saved.ClientID != req.ClientID || saved.ClientSecret != req.ClientSecret ||
		saved.AuthURL != req.AuthURL || saved.TokenURL != req.TokenURL {
		t.Fatalf("saved credentials metadata mismatch: %+v", saved)
	}
	var tok oauth2.Token
	if err := json.Unmarshal([]byte(saved.TokenJSON), &tok); err != nil {
		t.Fatalf("unmarshal saved token: %v", err)
	}
	if tok.AccessToken != "loopback-access-token" || tok.RefreshToken != "loopback-refresh-token" {
		t.Fatalf("unexpected saved token fields: %q / %q", tok.AccessToken, tok.RefreshToken)
	}

	rawVault, err := os.ReadFile(vaultPath)
	if err != nil {
		t.Fatalf("read vault file: %v", err)
	}
	for _, secret := range []string{"loopback-access-token", "loopback-refresh-token", req.ClientSecret} {
		if bytes.Contains(rawVault, []byte(secret)) {
			t.Fatalf("vault file leaked plaintext secret %q", secret)
		}
	}

	// Listener must be closed after completion.
	u, err := url.Parse(session.RedirectURL)
	if err != nil {
		t.Fatalf("parse RedirectURL: %v", err)
	}
	rebind, err := net.Listen("tcp", u.Host)
	if err != nil {
		t.Fatalf("expected loopback port %q to be released after completion: %v", u.Host, err)
	}
	_ = rebind.Close()

	assertNoRcloneConf(t, rcloneConfPath)
}

func TestOAuthService_PortBusyFallsBackToManual(t *testing.T) {
	vault, _, rcloneConfPath := openTestVault(t)
	svc := NewOAuthService(vault)

	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("bind dummy listener: %v", err)
	}
	defer occupied.Close()

	var gotCode atomic.Value
	tokenSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseForm(); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		gotCode.Store(r.FormValue("code"))
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"access_token":  "manual-access-token",
			"refresh_token": "manual-refresh-token",
			"token_type":    "Bearer",
			"expires_in":    3600,
		})
	}))
	defer tokenSrv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	session, err := svc.StartOAuth(ctx, StartOAuthRequest{
		AccountKey: "acct-manual-fallback",
		Provider:   "onedrive",
		AuthURL:    tokenSrv.URL + "/auth",
		TokenURL:   tokenSrv.URL + "/token",
		Region:     "global",
		ListenAddr: occupied.Addr().String(),
	})
	if err != nil {
		t.Fatalf("StartOAuth should fall back to manual, got error: %v", err)
	}
	if session.Mode != "manual" {
		t.Fatalf("session.Mode = %q, want %q", session.Mode, "manual")
	}
	if session.FallbackReason == "" {
		t.Fatalf("expected non-empty FallbackReason when port is occupied")
	}
	if session.AuthURL == "" {
		t.Fatalf("expected non-empty AuthURL in manual fallback")
	}

	creds, err := svc.CompleteOAuth(ctx, CompleteOAuthRequest{
		SessionID:         session.SessionID,
		CodeOrCallbackURL: "manual-code-1",
	})
	if err != nil {
		t.Fatalf("CompleteOAuth failed: %v", err)
	}
	if got, _ := gotCode.Load().(string); got != "manual-code-1" {
		t.Fatalf("token exchange code = %q, want %q", got, "manual-code-1")
	}

	var tok oauth2.Token
	if err := json.Unmarshal([]byte(creds.TokenJSON), &tok); err != nil {
		t.Fatalf("unmarshal token: %v", err)
	}
	if tok.AccessToken != "manual-access-token" {
		t.Fatalf("access_token = %q, want %q", tok.AccessToken, "manual-access-token")
	}

	saved, err := vault.Get("acct-manual-fallback")
	if err != nil {
		t.Fatalf("vault.Get failed: %v", err)
	}
	if saved.TokenJSON != creds.TokenJSON || saved.Region != "global" {
		t.Fatalf("saved credentials mismatch: %+v", saved)
	}

	assertNoRcloneConf(t, rcloneConfPath)
}

func TestOAuthService_CompleteOAuth_CallbackURLAndStateCheck(t *testing.T) {
	vault, _, rcloneConfPath := openTestVault(t)
	svc := NewOAuthService(vault)

	var gotCode atomic.Value
	tokenSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseForm(); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		gotCode.Store(r.FormValue("code"))
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"access_token":  "url-access-token",
			"refresh_token": "url-refresh-token",
			"token_type":    "Bearer",
			"expires_in":    3600,
		})
	}))
	defer tokenSrv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	session, err := svc.StartOAuth(ctx, StartOAuthRequest{
		AccountKey: "acct-headless-url",
		Provider:   "dropbox",
		AuthURL:    tokenSrv.URL + "/auth",
		TokenURL:   tokenSrv.URL + "/token",
		Headless:   true,
	})
	if err != nil {
		t.Fatalf("StartOAuth(Headless) failed: %v", err)
	}
	if session.Mode != "manual" {
		t.Fatalf("session.Mode = %q, want %q", session.Mode, "manual")
	}
	if session.RedirectURL != oauthutil.RedirectLocalhostURL {
		t.Fatalf("RedirectURL = %q, want %q", session.RedirectURL, oauthutil.RedirectLocalhostURL)
	}

	// Wrong state and explicit empty state must fail without closing the session.
	if _, err := svc.CompleteOAuth(ctx, CompleteOAuthRequest{
		SessionID:         session.SessionID,
		CodeOrCallbackURL: "http://localhost:53682/?code=bad-code&state=wrong-state",
	}); err == nil {
		t.Fatalf("expected error for wrong state")
	}
	if _, err := svc.CompleteOAuth(ctx, CompleteOAuthRequest{
		SessionID:         session.SessionID,
		CodeOrCallbackURL: "http://localhost:53682/?code=abc&state=",
	}); err == nil {
		t.Fatalf("expected error for explicit empty state=")
	}
	if _, err := svc.CompleteOAuth(ctx, CompleteOAuthRequest{
		SessionID:         session.SessionID,
		CodeOrCallbackURL: "?code=abc&state=",
	}); err == nil {
		t.Fatalf("expected error for query string with explicit empty state=")
	}

	// OAuth error parameter must fail without closing the session.
	if _, err := svc.CompleteOAuth(ctx, CompleteOAuthRequest{
		SessionID:         session.SessionID,
		CodeOrCallbackURL: "http://localhost:53682/?error=access_denied&error_description=user+declined&state=" + url.QueryEscape(session.State),
	}); err == nil {
		t.Fatalf("expected error for OAuth error callback URL")
	}

	// Valid callback URL must succeed and persist credentials.
	validURL := "http://localhost:53682/?code=url-code&state=" + url.QueryEscape(session.State)
	creds, err := svc.CompleteOAuth(ctx, CompleteOAuthRequest{
		SessionID:         session.SessionID,
		CodeOrCallbackURL: validURL,
	})
	if err != nil {
		t.Fatalf("CompleteOAuth(valid callback URL) failed: %v", err)
	}
	if got, _ := gotCode.Load().(string); got != "url-code" {
		t.Fatalf("token exchange code = %q, want %q", got, "url-code")
	}

	saved, err := vault.Get("acct-headless-url")
	if err != nil {
		t.Fatalf("vault.Get failed: %v", err)
	}
	if saved.TokenJSON != creds.TokenJSON {
		t.Fatalf("saved TokenJSON mismatch")
	}

	select {
	case res := <-session.ResultCh:
		if res.Err != nil {
			t.Fatalf("ResultCh error: %v", res.Err)
		}
	case <-ctx.Done():
		t.Fatalf("timed out waiting for ResultCh")
	}

	// Completing the same session a second time must return an error.
	if _, err := svc.CompleteOAuth(ctx, CompleteOAuthRequest{
		SessionID:         session.SessionID,
		CodeOrCallbackURL: validURL,
	}); err == nil {
		t.Fatalf("expected error when completing already completed session")
	}

	assertNoRcloneConf(t, rcloneConfPath)
}

func TestOAuthService_CancelOAuthReleasesPort(t *testing.T) {
	vault, _, rcloneConfPath := openTestVault(t)
	svc := NewOAuthService(vault)

	probe, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve free port: %v", err)
	}
	addr := probe.Addr().String()
	_ = probe.Close()

	ctx := context.Background()
	session, err := svc.StartOAuth(ctx, StartOAuthRequest{
		AccountKey: "acct-cancel",
		Provider:   "gdrive",
		ListenAddr: addr,
	})
	if err != nil {
		t.Fatalf("StartOAuth failed: %v", err)
	}
	if session.Mode != "loopback" {
		t.Fatalf("session.Mode = %q, want %q", session.Mode, "loopback")
	}

	if err := svc.CancelOAuth(session.SessionID); err != nil {
		t.Fatalf("CancelOAuth failed: %v", err)
	}

	// Port must be immediately re-bindable.
	rebind, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatalf("net.Listen(%q) after CancelOAuth failed: %v", addr, err)
	}
	_ = rebind.Close()

	select {
	case res := <-session.ResultCh:
		if res.Err == nil {
			t.Fatalf("expected cancellation error on ResultCh")
		}
	case <-time.After(time.Second):
		t.Fatalf("timed out waiting for ResultCh after CancelOAuth")
	}

	if err := svc.CancelOAuth(session.SessionID); err == nil {
		t.Fatalf("expected error on duplicate CancelOAuth")
	}

	assertNoRcloneConf(t, rcloneConfPath)
}

func TestOAuthService_PKCEVerifierForwarded(t *testing.T) {
	vault, _, rcloneConfPath := openTestVault(t)
	svc := NewOAuthService(vault)

	var gotVerifier atomic.Value
	tokenSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseForm(); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		gotVerifier.Store(r.FormValue("code_verifier"))
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"access_token": "pkce-access-token",
			"token_type":   "Bearer",
			"expires_in":   3600,
		})
	}))
	defer tokenSrv.Close()

	opts := &oauthutil.Options{
		OAuth2Config: &oauthutil.Config{
			ClientID: "pkce-client",
			AuthURL:  tokenSrv.URL + "/auth",
			TokenURL: tokenSrv.URL + "/token",
			Scopes:   []string{"read"},
			UsePKCE:  true,
		},
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	session, err := svc.startOAuthWithConfig(ctx, StartOAuthRequest{
		AccountKey: "acct-pkce",
		Provider:   "gdrive",
		Headless:   true,
	}, opts)
	if err != nil {
		t.Fatalf("startOAuthWithConfig failed: %v", err)
	}

	parsedAuthURL, err := url.Parse(session.AuthURL)
	if err != nil {
		t.Fatalf("parse AuthURL: %v", err)
	}
	challenge := parsedAuthURL.Query().Get("code_challenge")
	method := parsedAuthURL.Query().Get("code_challenge_method")
	if challenge == "" {
		t.Fatalf("expected non-empty code_challenge in AuthURL: %q", session.AuthURL)
	}
	if method != "S256" {
		t.Fatalf("code_challenge_method = %q, want %q", method, "S256")
	}

	if _, err := svc.CompleteOAuth(ctx, CompleteOAuthRequest{
		SessionID:         session.SessionID,
		CodeOrCallbackURL: "pkce-code",
	}); err != nil {
		t.Fatalf("CompleteOAuth failed: %v", err)
	}

	verifier, _ := gotVerifier.Load().(string)
	if verifier == "" {
		t.Fatalf("expected token exchange to receive non-empty code_verifier")
	}
	sum := sha256.Sum256([]byte(verifier))
	wantChallenge := base64.RawURLEncoding.EncodeToString(sum[:])
	if challenge != wantChallenge {
		t.Fatalf("code_challenge = %q does not match S256(code_verifier) = %q", challenge, wantChallenge)
	}

	assertNoRcloneConf(t, rcloneConfPath)
}

func TestOAuthService_SessionTimeoutReleasesPort(t *testing.T) {
	vault, _, rcloneConfPath := openTestVault(t)
	svc := NewOAuthService(vault)
	svc.SetSessionTimeout(60 * time.Millisecond)

	probe, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve free port: %v", err)
	}
	addr := probe.Addr().String()
	_ = probe.Close()

	session, err := svc.StartOAuth(context.Background(), StartOAuthRequest{
		AccountKey: "acct-timeout",
		Provider:   "gdrive",
		ListenAddr: addr,
	})
	if err != nil {
		t.Fatalf("StartOAuth failed: %v", err)
	}
	if session.Mode != "loopback" {
		t.Fatalf("session.Mode = %q, want loopback", session.Mode)
	}

	select {
	case res := <-session.ResultCh:
		if !errors.Is(res.Err, context.DeadlineExceeded) {
			t.Fatalf("expected DeadlineExceeded on timeout, got %v", res.Err)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for OAuth session expiration")
	}

	rebind, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatalf("expected port %q to be released after session timeout: %v", addr, err)
	}
	_ = rebind.Close()

	assertNoRcloneConf(t, rcloneConfPath)
}
