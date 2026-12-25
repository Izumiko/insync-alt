package rpc_test

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"

	"insync-alt/pkg/ipc"
)

func startRPCTestHTTPProxy(t *testing.T, wantAuthHeader string) (string, *atomic.Int64) {
	t.Helper()
	var hits atomic.Int64
	directClient := &http.Client{Transport: &http.Transport{Proxy: nil}}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if wantAuthHeader != "" && r.Header.Get("Proxy-Authorization") != wantAuthHeader {
			w.Header().Set("Proxy-Authenticate", `Basic realm="rpc-test"`)
			http.Error(w, "proxy auth required", http.StatusProxyAuthRequired)
			return
		}
		hits.Add(1)
		outReq := r.Clone(r.Context())
		outReq.RequestURI = ""
		outReq.Header.Del("Proxy-Authorization")
		outReq.Header.Del("Proxy-Connection")

		resp, err := directClient.Do(outReq)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		defer resp.Body.Close()
		for k, vals := range resp.Header {
			for _, v := range vals {
				w.Header().Add(k, v)
			}
		}
		w.WriteHeader(resp.StatusCode)
		_, _ = io.Copy(w, resp.Body)
	}))
	t.Cleanup(srv.Close)

	u, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatalf("parse proxy URL: %v", err)
	}
	return u.Host, &hits
}

func TestRPC_AccountProxyLifecycleAndRedaction(t *testing.T) {
	h := newRPCHarness(t)
	dav := newTestDAVServer(t, "alice", "pass")
	tokSrv := newOAuthTokenServer(t, "access-1", "refresh-1")
	proxyAddr, proxyHits := startRPCTestHTTPProxy(t, "")

	var addRes ipc.AddWebDAVResult
	h.mustCall(ipc.MethodAccountAddWebDAV, ipc.AddWebDAVParams{
		DisplayName: "DAV With SOCKS",
		URL:         dav.server.URL,
		Vendor:      "other",
		User:        "alice",
		Password:    "pass",
		Proxy: &ipc.ProxyInput{
			Mode:     "socks5",
			Address:  "socks5h://127.0.0.1:1080",
			Username: "suser",
			Password: "MY-SOCKS-SECRET",
		},
	}, &addRes)

	acctID := addRes.Account.ID
	if addRes.Account.Proxy.Mode != "socks5" ||
		addRes.Account.Proxy.Address != "127.0.0.1:1080" ||
		addRes.Account.Proxy.Username != "suser" ||
		!addRes.Account.Proxy.HasPassword {
		t.Fatalf("unexpected AddWebDAV Account.Proxy: %+v", addRes.Account.Proxy)
	}
	rawJSON, err := json.Marshal(addRes.Account)
	if err != nil {
		t.Fatalf("marshal AccountInfo: %v", err)
	}
	if strings.Contains(string(rawJSON), "MY-SOCKS-SECRET") {
		t.Fatalf("AccountInfo JSON leaked proxy password: %s", string(rawJSON))
	}

	acctState, err := h.store.GetAccount(context.Background(), acctID)
	if err != nil {
		t.Fatalf("store.GetAccount: %v", err)
	}
	creds, err := h.vault.Get(acctState.CredentialKey)
	if err != nil {
		t.Fatalf("vault.Get: %v", err)
	}
	if creds.ProxyMode != "socks5" || creds.ProxyAddress != "127.0.0.1:1080" || creds.ProxyUsername != "suser" || creds.ProxyPassword != "MY-SOCKS-SECRET" {
		t.Fatalf("unexpected vault proxy creds: %+v", creds)
	}

	// Verify account.list surfaces sanitized Proxy metadata.
	var listRes ipc.AccountListResult
	h.mustCall(ipc.MethodAccountList, nil, &listRes)
	found := false
	for _, a := range listRes.Accounts {
		if a.ID == acctID {
			found = true
			if a.Proxy.Mode != "socks5" || !a.Proxy.HasPassword {
				t.Fatalf("account.list missing proxy info: %+v", a.Proxy)
			}
		}
	}
	if !found {
		t.Fatalf("account %q not returned in account.list", acctID)
	}

	// Update proxy mode/address without specifying Password -> preserves existing password and invalidates stores.
	beforeInvalid := h.invalidCount.Load()
	var setRes ipc.AccountSetProxyResult
	h.mustCall(ipc.MethodAccountSetProxy, ipc.AccountSetProxyParams{
		AccountID: acctID,
		Proxy: &ipc.ProxyInput{
			Mode:     "http",
			Address:  "http://" + proxyAddr,
			Username: "huser",
		},
	}, &setRes)
	if h.invalidCount.Load() <= beforeInvalid {
		t.Fatalf("expected InvalidateAccount call on set_proxy, before=%d after=%d", beforeInvalid, h.invalidCount.Load())
	}
	if setRes.Account.Proxy.Mode != "http" || setRes.Account.Proxy.Address != proxyAddr || setRes.Account.Proxy.Username != "huser" || !setRes.Account.Proxy.HasPassword {
		t.Fatalf("unexpected set_proxy result: %+v", setRes.Account.Proxy)
	}
	creds, err = h.vault.Get(acctState.CredentialKey)
	if err != nil {
		t.Fatalf("vault.Get after preserve: %v", err)
	}
	if creds.ProxyPassword != "MY-SOCKS-SECRET" {
		t.Fatalf("expected saved proxy password preserved, got %q", creds.ProxyPassword)
	}

	// Clear saved proxy password while staying in http mode.
	var clearRes ipc.AccountSetProxyResult
	h.mustCall(ipc.MethodAccountSetProxy, ipc.AccountSetProxyParams{
		AccountID: acctID,
		Proxy: &ipc.ProxyInput{
			Mode:          "http",
			Address:       proxyAddr,
			Username:      "huser",
			ClearPassword: true,
		},
	}, &clearRes)
	if clearRes.Account.Proxy.HasPassword {
		t.Fatalf("expected HasPassword=false after ClearPassword, got %+v", clearRes.Account.Proxy)
	}
	creds, _ = h.vault.Get(acctState.CredentialKey)
	if creds.ProxyPassword != "" {
		t.Fatalf("expected vault ProxyPassword cleared, got %q", creds.ProxyPassword)
	}

	// Switch back to direct.
	var directRes ipc.AccountSetProxyResult
	h.mustCall(ipc.MethodAccountSetProxy, ipc.AccountSetProxyParams{
		AccountID: acctID,
		Proxy:     &ipc.ProxyInput{Mode: "direct"},
	}, &directRes)
	if directRes.Account.Proxy.Mode != "direct" || directRes.Account.Proxy.Address != "" || directRes.Account.Proxy.Username != "" || directRes.Account.Proxy.HasPassword {
		t.Fatalf("expected clean direct proxy state, got %+v", directRes.Account.Proxy)
	}

	// Invalid proxy returns CodeInvalidParams and redacts password.
	errResp := h.expectRPCCode(ipc.MethodAccountSetProxy, ipc.AccountSetProxyParams{
		AccountID: acctID,
		Proxy: &ipc.ProxyInput{
			Mode:     "socks5",
			Address:  "missing-port",
			Username: "u",
			Password: "SECRET_BAD_PROXY_PASS",
		},
	}, ipc.CodeInvalidParams)
	if errResp != nil && strings.Contains(errResp.Message, "SECRET_BAD_PROXY_PASS") {
		t.Fatalf("RPC error leaked proxy password: %q", errResp.Message)
	}

	// Missing account returns CodeNotFound.
	h.expectRPCCode(ipc.MethodAccountSetProxy, ipc.AccountSetProxyParams{
		AccountID: "acct-does-not-exist",
		Proxy:     &ipc.ProxyInput{Mode: "direct"},
	}, ipc.CodeNotFound)

	// Invalid proxy rejected on start_oauth.
	h.expectRPCCode(ipc.MethodAccountStartOAuth, ipc.StartOAuthParams{
		Provider: "gdrive",
		Headless: true,
		Proxy: &ipc.ProxyInput{
			Mode:    "http",
			Address: "socks5://127.0.0.1:1080",
		},
	}, ipc.CodeInvalidParams)

	// OAuth account creation through HTTP proxy + reauth preserve vs override.
	proxyHits.Store(0)
	var startRes ipc.StartOAuthResult
	h.mustCall(ipc.MethodAccountStartOAuth, ipc.StartOAuthParams{
		Provider:     "gdrive",
		DisplayName:  "OAuth Proxied",
		ClientID:     "cid",
		ClientSecret: "csec",
		AuthURL:      tokSrv.URL + "/auth",
		TokenURL:     tokSrv.URL + "/token",
		Headless:     true,
		Proxy: &ipc.ProxyInput{
			Mode:     "http",
			Address:  proxyAddr,
			Username: "ouser",
			Password: "OPASS-SECRET",
		},
	}, &startRes)

	var compRes ipc.CompleteOAuthResult
	h.mustCall(ipc.MethodAccountCompleteOAuth, ipc.CompleteOAuthParams{
		SessionID:         startRes.SessionID,
		CodeOrCallbackURL: startRes.RedirectURL + "?code=auth-1&state=" + url.QueryEscape(startRes.State),
	}, &compRes)
	if proxyHits.Load() == 0 {
		t.Fatalf("expected OAuth token exchange to go through proxy")
	}
	if compRes.Account.Proxy.Mode != "http" || compRes.Account.Proxy.Address != proxyAddr || !compRes.Account.Proxy.HasPassword {
		t.Fatalf("unexpected OAuth Account.Proxy: %+v", compRes.Account.Proxy)
	}

	// Reauth with Proxy == nil preserves existing proxy and hits proxy again.
	proxyHits.Store(0)
	var reauthRes ipc.AccountReauthResult
	h.mustCall(ipc.MethodAccountReauth, ipc.AccountReauthParams{
		AccountID: compRes.Account.ID,
		Headless:  true,
	}, &reauthRes)
	if reauthRes.OAuth == nil {
		t.Fatalf("expected non-nil OAuth in reauth result")
	}
	var reauthCompRes ipc.CompleteOAuthResult
	h.mustCall(ipc.MethodAccountCompleteOAuth, ipc.CompleteOAuthParams{
		SessionID:         reauthRes.OAuth.SessionID,
		CodeOrCallbackURL: reauthRes.OAuth.RedirectURL + "?code=auth-2&state=" + url.QueryEscape(reauthRes.OAuth.State),
	}, &reauthCompRes)
	if proxyHits.Load() == 0 {
		t.Fatalf("expected reauth without Proxy override to reuse stored proxy")
	}
	if reauthCompRes.Account.Proxy.Mode != "http" || !reauthCompRes.Account.Proxy.HasPassword {
		t.Fatalf("expected reauth to preserve proxy metadata, got %+v", reauthCompRes.Account.Proxy)
	}

	// Reauth switching explicitly to direct bypasses proxy.
	proxyHits.Store(0)
	var directReauthRes ipc.AccountReauthResult
	h.mustCall(ipc.MethodAccountReauth, ipc.AccountReauthParams{
		AccountID: compRes.Account.ID,
		Headless:  true,
		Proxy:     &ipc.ProxyInput{Mode: "direct"},
	}, &directReauthRes)
	if directReauthRes.OAuth == nil {
		t.Fatalf("expected non-nil OAuth in direct reauth result")
	}
	var directCompRes ipc.CompleteOAuthResult
	h.mustCall(ipc.MethodAccountCompleteOAuth, ipc.CompleteOAuthParams{
		SessionID:         directReauthRes.OAuth.SessionID,
		CodeOrCallbackURL: directReauthRes.OAuth.RedirectURL + "?code=auth-3&state=" + url.QueryEscape(directReauthRes.OAuth.State),
	}, &directCompRes)
	if proxyHits.Load() != 0 {
		t.Fatalf("expected reauth with direct override to bypass proxy, got hits=%d", proxyHits.Load())
	}
	if directCompRes.Account.Proxy.Mode != "direct" || directCompRes.Account.Proxy.HasPassword || directCompRes.Account.Proxy.Address != "" {
		t.Fatalf("expected direct proxy after override, got %+v", directCompRes.Account.Proxy)
	}

	// Test URL userinfo & secret redaction when proxy dial fails during CompleteOAuth.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	closedProxyAddr := ln.Addr().String()
	_ = ln.Close()

	var failStart ipc.StartOAuthResult
	h.mustCall(ipc.MethodAccountStartOAuth, ipc.StartOAuthParams{
		Provider:     "gdrive",
		DisplayName:  "Fail Proxy Redact",
		ClientID:     "cid",
		ClientSecret: "csec",
		AuthURL:      tokSrv.URL + "/auth",
		TokenURL:     tokSrv.URL + "/token",
		Headless:     true,
		Proxy: &ipc.ProxyInput{
			Mode:     "http",
			Address:  closedProxyAddr,
			Username: "leakuser",
			Password: "TOP_SECRET_PROXY_URL_PASS",
		},
	}, &failStart)

	dialErr := h.expectRPCCode(ipc.MethodAccountCompleteOAuth, ipc.CompleteOAuthParams{
		SessionID:         failStart.SessionID,
		CodeOrCallbackURL: failStart.RedirectURL + "?code=auth-fail&state=" + url.QueryEscape(failStart.State),
	}, ipc.CodeInternalError)
	if dialErr != nil && (strings.Contains(dialErr.Message, "TOP_SECRET_PROXY_URL_PASS") || strings.Contains(dialErr.Message, "leakuser:TOP_SECRET")) {
		t.Fatalf("RPC error message leaked proxy URL credentials: %q", dialErr.Message)
	}

	logs := h.logBuf.String()
	for _, secret := range []string{"MY-SOCKS-SECRET", "OPASS-SECRET", "SECRET_BAD_PROXY_PASS", "TOP_SECRET_PROXY_URL_PASS"} {
		if strings.Contains(logs, secret) {
			t.Fatalf("RPC logs leaked proxy secret %q:\n%s", secret, logs)
		}
	}
}
