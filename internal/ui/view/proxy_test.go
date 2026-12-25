package view

import (
	"encoding/json"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/egoist/mygo/ui"

	"insync-alt/pkg/ipc"
)

func TestAccountsTab_PerAccountProxyAndAddAccountProxy(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)

	var (
		mu            sync.Mutex
		accounts      = []ipc.AccountInfo{{
			ID:          "a1",
			Provider:    "gdrive",
			DisplayName: "Work Drive",
			Status:      "active",
			Proxy:       ipc.ProxyInfo{Mode: "direct"},
			CreatedAt:   now,
			UpdatedAt:   now,
		}}
		setProxyCalls []ipc.AccountSetProxyParams
		gotDAV        *ipc.AddWebDAVParams
		gotOAuth      *ipc.StartOAuthParams
	)

	h := newViewTestHarness(t, TabAccounts, Options{}, func(req ipc.Request) (any, *ipc.RPCError) {
		mu.Lock()
		defer mu.Unlock()
		switch req.Method {
		case ipc.MethodDaemonSubscribe:
			return ipc.SubscribeResult{Subscribed: true}, nil
		case ipc.MethodDaemonStatus:
			return ipc.DaemonStatusResult{State: "idle", AccountCount: len(accounts)}, nil
		case ipc.MethodAccountList:
			return ipc.AccountListResult{Accounts: slices.Clone(accounts)}, nil
		case ipc.MethodMappingList:
			return ipc.MappingListResult{}, nil
		case ipc.MethodConflictList:
			return ipc.ConflictListResult{}, nil
		case ipc.MethodActivityList:
			return ipc.ActivityListResult{}, nil
		case ipc.MethodAccountSetProxy:
			var p ipc.AccountSetProxyParams
			if err := json.Unmarshal(req.Params, &p); err != nil {
				return nil, &ipc.RPCError{Code: ipc.CodeInvalidParams, Message: err.Error()}
			}
			setProxyCalls = append(setProxyCalls, p)
			for i := range accounts {
				if accounts[i].ID == p.AccountID && p.Proxy != nil {
					mode := strings.ToLower(strings.TrimSpace(p.Proxy.Mode))
					if mode == "" || mode == "direct" {
						accounts[i].Proxy = ipc.ProxyInfo{Mode: "direct"}
					} else {
						hasPW := accounts[i].Proxy.HasPassword
						if p.Proxy.ClearPassword {
							hasPW = false
						} else if p.Proxy.Password != "" {
							hasPW = true
						}
						accounts[i].Proxy = ipc.ProxyInfo{
							Mode:        mode,
							Address:     p.Proxy.Address,
							Username:    p.Proxy.Username,
							HasPassword: hasPW,
						}
					}
					return ipc.AccountSetProxyResult{Account: accounts[i]}, nil
				}
			}
			return nil, &ipc.RPCError{Code: ipc.CodeNotFound, Message: "account not found"}
		case ipc.MethodAccountAddWebDAV:
			var p ipc.AddWebDAVParams
			if err := json.Unmarshal(req.Params, &p); err != nil {
				return nil, &ipc.RPCError{Code: ipc.CodeInvalidParams, Message: err.Error()}
			}
			gotDAV = &p
			proxyInfo := ipc.ProxyInfo{Mode: "direct"}
			if p.Proxy != nil && strings.ToLower(strings.TrimSpace(p.Proxy.Mode)) != "" && strings.ToLower(strings.TrimSpace(p.Proxy.Mode)) != "direct" {
				proxyInfo = ipc.ProxyInfo{
					Mode:        strings.ToLower(strings.TrimSpace(p.Proxy.Mode)),
					Address:     p.Proxy.Address,
					Username:    p.Proxy.Username,
					HasPassword: p.Proxy.Password != "",
				}
			}
			acc := ipc.AccountInfo{
				ID:          "acct-dav-proxy",
				Provider:    "webdav",
				DisplayName: p.DisplayName,
				Status:      "active",
				Proxy:       proxyInfo,
				CreatedAt:   now,
				UpdatedAt:   now,
			}
			accounts = append(accounts, acc)
			return ipc.AddWebDAVResult{Account: acc}, nil
		case ipc.MethodAccountStartOAuth:
			var p ipc.StartOAuthParams
			if err := json.Unmarshal(req.Params, &p); err != nil {
				return nil, &ipc.RPCError{Code: ipc.CodeInvalidParams, Message: err.Error()}
			}
			gotOAuth = &p
			return ipc.StartOAuthResult{
				SessionID:   "sess-proxy",
				AccountID:   "acct-oauth",
				Mode:        "manual",
				AuthURL:     "https://example.invalid/auth",
				RedirectURL: "http://127.0.0.1:53682/",
			}, nil
		default:
			return nil, &ipc.RPCError{Code: ipc.CodeMethodNotFound, Message: req.Method}
		}
	})
	h.tt.SetLocale(LocaleEn)
	t.Cleanup(func() { h.tt.SetLocale("") })
	h.tt.Frame()

	// a. Initial account row renders Direct badge.
	if !h.tt.HasText("Direct") {
		t.Fatalf("expected Direct proxy badge on initial account row; texts=%v", h.tt.Texts())
	}

	// b. Open Proxy dialog for Work Drive and configure SOCKS5 proxy.
	if err := h.tt.Click("Proxy Work Drive"); err != nil {
		t.Fatalf("click Proxy Work Drive: %v", err)
	}
	h.selectOption("Proxy Mode", "SOCKS5")
	h.fillInput("Proxy Address", "127.0.0.1:1080")
	h.fillInput("Proxy Username", "suser")
	h.fillInput("Proxy Password", "UI_SOCKS_SECRET")
	if err := h.tt.Click("Save Proxy"); err != nil {
		t.Fatalf("click Save Proxy: %v", err)
	}

	// c. Verify status banner, badge update, RPC params, and no password leak.
	waitUntil(t, 2*time.Second, "SOCKS5 badge and saved toast", func() bool {
		h.tt.Frame()
		return h.tt.HasText("Proxy settings saved.") && h.tt.HasText("SOCKS5 127.0.0.1:1080")
	})

	mu.Lock()
	if len(setProxyCalls) != 1 {
		mu.Unlock()
		t.Fatalf("expected 1 account.set_proxy call, got %d", len(setProxyCalls))
	}
	call1 := setProxyCalls[0]
	mu.Unlock()
	if call1.AccountID != "a1" || call1.Proxy == nil ||
		call1.Proxy.Mode != "socks5" ||
		call1.Proxy.Address != "127.0.0.1:1080" ||
		call1.Proxy.Username != "suser" ||
		call1.Proxy.Password != "UI_SOCKS_SECRET" ||
		call1.Proxy.ClearPassword {
		t.Fatalf("unexpected first account.set_proxy params: %+v", call1)
	}
	if strings.Contains(strings.Join(h.tt.Texts(), "\n"), "UI_SOCKS_SECRET") {
		t.Fatalf("UI leaked proxy password into rendered texts")
	}

	// d. Reopen Proxy dialog: password input must be empty, Clear saved proxy password checkbox visible.
	if err := h.tt.Click("Proxy Work Drive"); err != nil {
		t.Fatalf("reopen Proxy Work Drive: %v", err)
	}
	pwNode, ok := h.tt.AccessByRole(ui.RoleTextField, "Proxy Password")
	if !ok {
		t.Fatalf("Proxy Password field not found when reopening dialog")
	}
	if pwNode.Value != "" {
		t.Fatalf("expected empty Proxy Password field on reopen, got %q", pwNode.Value)
	}
	if !h.tt.HasText("Clear saved proxy password") {
		t.Fatalf("expected Clear saved proxy password checkbox; texts=%v", h.tt.Texts())
	}
	if err := h.tt.Click("Clear saved proxy password"); err != nil {
		t.Fatalf("toggle Clear saved proxy password: %v", err)
	}
	if err := h.tt.Click("Save Proxy"); err != nil {
		t.Fatalf("save after clearing password: %v", err)
	}
	waitUntil(t, 2*time.Second, "clear-password set_proxy sent", func() bool {
		h.tt.Frame()
		mu.Lock()
		defer mu.Unlock()
		return len(setProxyCalls) == 2 && !h.tt.HasText("Proxy Settings")
	})

	mu.Lock()
	call2 := setProxyCalls[1]
	mu.Unlock()
	if call2.Proxy == nil || !call2.Proxy.ClearPassword || call2.Proxy.Password != "" {
		t.Fatalf("expected ClearPassword=true and empty Password, got %+v", call2.Proxy)
	}

	// e. Reopen Proxy dialog and switch back to Direct.
	if err := h.tt.Click("Proxy Work Drive"); err != nil {
		t.Fatalf("reopen Proxy Work Drive for Direct: %v", err)
	}
	h.selectOption("Proxy Mode", "Direct")
	if err := h.tt.Click("Save Proxy"); err != nil {
		t.Fatalf("save Direct proxy: %v", err)
	}
	waitUntil(t, 2*time.Second, "Direct badge restored", func() bool {
		h.tt.Frame()
		return h.tt.HasText("Direct") && !h.tt.HasText("SOCKS5 127.0.0.1:1080")
	})
	mu.Lock()
	if len(setProxyCalls) != 3 || setProxyCalls[2].Proxy == nil || setProxyCalls[2].Proxy.Mode != "direct" {
		mu.Unlock()
		t.Fatalf("expected third set_proxy call with mode=direct, got %+v", setProxyCalls)
	}
	mu.Unlock()

	// f. Add Account -> WebDAV with HTTP proxy.
	if err := h.tt.Click("Add Account"); err != nil {
		t.Fatalf("open Add Account for WebDAV: %v", err)
	}
	h.selectOption("Provider", "webdav")
	h.fillInput("Display Name", "DAV Proxy")
	h.fillInput("Server URL", "https://dav.example.com")
	h.selectOption("Proxy Mode", "HTTP")
	h.fillInput("Proxy Address", "127.0.0.1:8080")
	h.fillInput("Proxy Username", "huser")
	h.fillInput("Proxy Password", "DAV_PROXY_SECRET")
	if err := h.tt.Click("Save Account"); err != nil {
		t.Fatalf("click Save Account: %v", err)
	}

	waitUntil(t, 2*time.Second, "WebDAV account saved", func() bool {
		h.tt.Frame()
		return h.tt.HasText("WebDAV account saved.") && h.tt.HasText("HTTP 127.0.0.1:8080")
	})

	mu.Lock()
	davReq := gotDAV
	mu.Unlock()
	if davReq == nil || davReq.Proxy == nil ||
		davReq.Proxy.Mode != "http" ||
		davReq.Proxy.Address != "127.0.0.1:8080" ||
		davReq.Proxy.Username != "huser" ||
		davReq.Proxy.Password != "DAV_PROXY_SECRET" {
		t.Fatalf("unexpected account.add_webdav proxy params: %+v", davReq)
	}
	if strings.Contains(strings.Join(h.tt.Texts(), "\n"), "DAV_PROXY_SECRET") {
		t.Fatalf("UI leaked WebDAV proxy secret into texts")
	}

	// g. Add Account -> OAuth with SOCKS5 proxy.
	if err := h.tt.Click("Add Account"); err != nil {
		t.Fatalf("open Add Account for OAuth: %v", err)
	}
	h.selectOption("Proxy Mode", "SOCKS5")
	h.fillInput("Proxy Address", "127.0.0.1:1080")
	if err := h.tt.Click("Start Authorization"); err != nil {
		t.Fatalf("click Start Authorization: %v", err)
	}
	waitUntil(t, 2*time.Second, "OAuth auth URL displayed", func() bool {
		h.tt.Frame()
		return h.tt.HasText("https://example.invalid/auth")
	})

	mu.Lock()
	oaReq := gotOAuth
	mu.Unlock()
	if oaReq == nil || oaReq.Proxy == nil ||
		oaReq.Proxy.Mode != "socks5" ||
		oaReq.Proxy.Address != "127.0.0.1:1080" {
		t.Fatalf("unexpected account.start_oauth proxy params: %+v", oaReq)
	}
	if err := h.tt.Click("Cancel"); err != nil {
		t.Fatalf("click Cancel on OAuth dialog: %v", err)
	}
	h.tt.Frame()

	// h. Verify reactive graph hygiene.
	h.assertCleanGraph()
}
