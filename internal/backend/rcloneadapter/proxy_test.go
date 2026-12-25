package rcloneadapter

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"insync-alt/internal/backend"
	"insync-alt/internal/backend/credentials"
	"insync-alt/internal/state"
)

type testHTTPProxy struct {
	server *httptest.Server
	addr   string
	hits   atomic.Int64
}

func startTestHTTPProxy(t *testing.T, wantUser, wantPass string) *testHTTPProxy {
	t.Helper()

	directTransport := &http.Transport{Proxy: nil}
	t.Cleanup(directTransport.CloseIdleConnections)
	directClient := &http.Client{Transport: directTransport}

	p := &testHTTPProxy{}
	checkAuth := func(r *http.Request) bool {
		if wantUser == "" && wantPass == "" {
			return true
		}
		raw := strings.TrimSpace(r.Header.Get("Proxy-Authorization"))
		const prefix = "Basic "
		if !strings.HasPrefix(raw, prefix) {
			return false
		}
		decoded, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(raw, prefix))
		if err != nil {
			return false
		}
		return string(decoded) == wantUser+":"+wantPass
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !checkAuth(r) {
			w.Header().Set("Proxy-Authenticate", `Basic realm="test-proxy"`)
			http.Error(w, "proxy auth required", http.StatusProxyAuthRequired)
			return
		}
		p.hits.Add(1)

		if r.Method == http.MethodConnect {
			upstream, err := net.DialTimeout("tcp", r.Host, 5*time.Second)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadGateway)
				return
			}
			hj, ok := w.(http.Hijacker)
			if !ok {
				_ = upstream.Close()
				http.Error(w, "hijack unsupported", http.StatusInternalServerError)
				return
			}
			clientConn, bufRW, err := hj.Hijack()
			if err != nil {
				_ = upstream.Close()
				return
			}
			if _, err := clientConn.Write([]byte("HTTP/1.1 200 Connection Established\r\n\r\n")); err != nil {
				_ = upstream.Close()
				_ = clientConn.Close()
				return
			}
			if bufRW != nil && bufRW.Reader.Buffered() > 0 {
				buffered := make([]byte, bufRW.Reader.Buffered())
				if n, err := bufRW.Read(buffered); err == nil && n > 0 {
					_, _ = upstream.Write(buffered[:n])
				}
			}
			go func() {
				_, _ = io.Copy(upstream, clientConn)
				_ = upstream.Close()
			}()
			go func() {
				_, _ = io.Copy(clientConn, upstream)
				_ = clientConn.Close()
			}()
			return
		}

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
		t.Fatalf("parse http proxy URL %q: %v", srv.URL, err)
	}
	p.server = srv
	p.addr = u.Host
	return p
}

type testSOCKS5Proxy struct {
	listener net.Listener
	addr     string
	hits     atomic.Int64
}

func startTestSOCKS5Proxy(t *testing.T, wantUser, wantPass string) *testSOCKS5Proxy {
	t.Helper()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen socks5 proxy: %v", err)
	}
	p := &testSOCKS5Proxy{
		listener: ln,
		addr:     ln.Addr().String(),
	}
	t.Cleanup(func() {
		_ = ln.Close()
	})

	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go p.handleConn(conn, wantUser, wantPass)
		}
	}()
	return p
}

func (p *testSOCKS5Proxy) handleConn(conn net.Conn, wantUser, wantPass string) {
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))

	var hdr [2]byte
	if _, err := io.ReadFull(conn, hdr[:]); err != nil || hdr[0] != 0x05 {
		return
	}
	methods := make([]byte, int(hdr[1]))
	if _, err := io.ReadFull(conn, methods); err != nil {
		return
	}

	requireAuth := wantUser != "" || wantPass != ""
	if requireAuth {
		hasUserPass := false
		for _, m := range methods {
			if m == 0x02 {
				hasUserPass = true
				break
			}
		}
		if !hasUserPass {
			_, _ = conn.Write([]byte{0x05, 0xFF})
			return
		}
		if _, err := conn.Write([]byte{0x05, 0x02}); err != nil {
			return
		}
		var authHdr [2]byte
		if _, err := io.ReadFull(conn, authHdr[:]); err != nil || authHdr[0] != 0x01 {
			return
		}
		uBuf := make([]byte, int(authHdr[1]))
		if _, err := io.ReadFull(conn, uBuf); err != nil {
			return
		}
		var pLen [1]byte
		if _, err := io.ReadFull(conn, pLen[:]); err != nil {
			return
		}
		pBuf := make([]byte, int(pLen[0]))
		if _, err := io.ReadFull(conn, pBuf); err != nil {
			return
		}
		if string(uBuf) != wantUser || string(pBuf) != wantPass {
			_, _ = conn.Write([]byte{0x01, 0x01})
			return
		}
		if _, err := conn.Write([]byte{0x01, 0x00}); err != nil {
			return
		}
	} else {
		if _, err := conn.Write([]byte{0x05, 0x00}); err != nil {
			return
		}
	}

	var reqHdr [4]byte
	if _, err := io.ReadFull(conn, reqHdr[:]); err != nil || reqHdr[0] != 0x05 || reqHdr[1] != 0x01 {
		_, _ = conn.Write([]byte{0x05, 0x07, 0x00, 0x01, 0, 0, 0, 0, 0, 0})
		return
	}

	var host string
	switch reqHdr[3] {
	case 0x01:
		var ip [4]byte
		if _, err := io.ReadFull(conn, ip[:]); err != nil {
			return
		}
		host = net.IP(ip[:]).String()
	case 0x03:
		var dLen [1]byte
		if _, err := io.ReadFull(conn, dLen[:]); err != nil {
			return
		}
		dom := make([]byte, int(dLen[0]))
		if _, err := io.ReadFull(conn, dom); err != nil {
			return
		}
		host = string(dom)
	case 0x04:
		var ip [16]byte
		if _, err := io.ReadFull(conn, ip[:]); err != nil {
			return
		}
		host = net.IP(ip[:]).String()
	default:
		_, _ = conn.Write([]byte{0x05, 0x08, 0x00, 0x01, 0, 0, 0, 0, 0, 0})
		return
	}

	var portBytes [2]byte
	if _, err := io.ReadFull(conn, portBytes[:]); err != nil {
		return
	}
	port := binary.BigEndian.Uint16(portBytes[:])

	upstream, err := net.DialTimeout("tcp", net.JoinHostPort(host, strconv.Itoa(int(port))), 5*time.Second)
	if err != nil {
		_, _ = conn.Write([]byte{0x05, 0x05, 0x00, 0x01, 0, 0, 0, 0, 0, 0})
		return
	}
	defer upstream.Close()

	p.hits.Add(1)
	if _, err := conn.Write([]byte{0x05, 0x00, 0x00, 0x01, 0, 0, 0, 0, 0, 0}); err != nil {
		return
	}
	_ = conn.SetDeadline(time.Time{})

	done := make(chan struct{}, 2)
	go func() {
		_, _ = io.Copy(upstream, conn)
		done <- struct{}{}
	}()
	go func() {
		_, _ = io.Copy(conn, upstream)
		done <- struct{}{}
	}()
	<-done
}

func TestNormalizeAndBuildProxyURL(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name     string
		in       ProxyConfig
		wantNorm ProxyConfig
		wantURL  string
		wantErr  bool
	}{
		{
			name:     "empty defaults to direct and strips fields",
			in:       ProxyConfig{Mode: "", Address: "127.0.0.1:8080", Username: "u", Password: "p"},
			wantNorm: ProxyConfig{Mode: ProxyModeDirect},
			wantURL:  "",
		},
		{
			name:     "direct case insensitive",
			in:       ProxyConfig{Mode: " DIRECT "},
			wantNorm: ProxyConfig{Mode: ProxyModeDirect},
			wantURL:  "",
		},
		{
			name:     "http host port",
			in:       ProxyConfig{Mode: "http", Address: " 127.0.0.1:8080 ", Username: " alice ", Password: "p@s"},
			wantNorm: ProxyConfig{Mode: ProxyModeHTTP, Address: "127.0.0.1:8080", Username: "alice", Password: "p@s"},
			wantURL:  "http://alice:p%40s@127.0.0.1:8080",
		},
		{
			name:     "http scheme stripped on normalize",
			in:       ProxyConfig{Mode: "http", Address: "http://127.0.0.1:8080"},
			wantNorm: ProxyConfig{Mode: ProxyModeHTTP, Address: "127.0.0.1:8080"},
			wantURL:  "http://127.0.0.1:8080",
		},
		{
			name:     "socks5h normalized to socks5 address",
			in:       ProxyConfig{Mode: "SOCKS5", Address: "socks5h://[::1]:1080", Username: "u"},
			wantNorm: ProxyConfig{Mode: ProxyModeSOCKS5, Address: "[::1]:1080", Username: "u"},
			wantURL:  "socks5://u@[::1]:1080",
		},
		{
			name:    "missing address for http",
			in:      ProxyConfig{Mode: ProxyModeHTTP},
			wantErr: true,
		},
		{
			name:    "scheme mismatch http vs socks5",
			in:      ProxyConfig{Mode: ProxyModeHTTP, Address: "socks5://127.0.0.1:1080"},
			wantErr: true,
		},
		{
			name:    "scheme mismatch socks5 vs http",
			in:      ProxyConfig{Mode: ProxyModeSOCKS5, Address: "http://127.0.0.1:8080"},
			wantErr: true,
		},
		{
			name:    "embedded userinfo rejected",
			in:      ProxyConfig{Mode: ProxyModeSOCKS5, Address: "socks5://user:pass@127.0.0.1:1080"},
			wantErr: true,
		},
		{
			name:    "path rejected",
			in:      ProxyConfig{Mode: ProxyModeHTTP, Address: "http://127.0.0.1:8080/sub"},
			wantErr: true,
		},
		{
			name:    "missing port rejected",
			in:      ProxyConfig{Mode: ProxyModeHTTP, Address: "127.0.0.1"},
			wantErr: true,
		},
		{
			name:    "port out of range rejected",
			in:      ProxyConfig{Mode: ProxyModeSOCKS5, Address: "127.0.0.1:70000"},
			wantErr: true,
		},
		{
			name:    "unsupported mode rejected",
			in:      ProxyConfig{Mode: "ftp", Address: "127.0.0.1:21"},
			wantErr: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			norm, err := NormalizeProxyConfig(tc.in)
			gotURL, urlErr := BuildProxyURL(tc.in)
			if tc.wantErr {
				if !errors.Is(err, ErrInvalidProxy) || !errors.Is(urlErr, ErrInvalidProxy) {
					t.Fatalf("expected ErrInvalidProxy, got normErr=%v urlErr=%v", err, urlErr)
				}
				return
			}
			if err != nil || urlErr != nil {
				t.Fatalf("unexpected error: normErr=%v urlErr=%v", err, urlErr)
			}
			if norm != tc.wantNorm {
				t.Fatalf("norm mismatch: got %+v, want %+v", norm, tc.wantNorm)
			}
			if gotURL != tc.wantURL {
				t.Fatalf("url mismatch: got %q, want %q", gotURL, tc.wantURL)
			}
		})
	}
}

func TestNewProxyHTTPClient_DirectIgnoresEnv(t *testing.T) {
	t.Setenv("HTTP_PROXY", "http://127.0.0.1:1")
	t.Setenv("HTTPS_PROXY", "http://127.0.0.1:1")
	t.Setenv("ALL_PROXY", "socks5://127.0.0.1:1")

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("ok-direct"))
	}))
	defer srv.Close()

	client, err := NewProxyHTTPClient(ProxyConfig{Mode: ProxyModeDirect})
	if err != nil {
		t.Fatalf("NewProxyHTTPClient: %v", err)
	}
	resp, err := client.Get(srv.URL)
	if err != nil {
		t.Fatalf("client.Get direct failed: %v", err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if string(body) != "ok-direct" {
		t.Fatalf("unexpected body %q, want ok-direct", string(body))
	}
}

func TestManager_PerAccountProxyIsolationAndInvalidate(t *testing.T) {
	for _, k := range []string{"HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy", "all_proxy"} {
		t.Setenv(k, "")
	}

	ctx := context.Background()
	ws := newWebDAVTestServer(t, "alice", "secret-pass")
	httpProxy := startTestHTTPProxy(t, "huser", "hpass")
	socksProxy := startTestSOCKS5Proxy(t, "suser", "spass")

	vault, _, rcloneConfPath := openTestVault(t)
	defer assertNoRcloneConf(t, rcloneConfPath)

	accounts := []struct {
		id    string
		creds credentials.Credentials
	}{
		{
			id: "acct-http",
			creds: credentials.Credentials{
				WebDAVURL:     ws.server.URL,
				WebDAVUser:    "alice",
				WebDAVPass:    "secret-pass",
				WebDAVVendor:  "other",
				ProxyMode:     ProxyModeHTTP,
				ProxyAddress:  httpProxy.addr,
				ProxyUsername: "huser",
				ProxyPassword: "hpass",
			},
		},
		{
			id: "acct-socks",
			creds: credentials.Credentials{
				WebDAVURL:     ws.server.URL,
				WebDAVUser:    "alice",
				WebDAVPass:    "secret-pass",
				WebDAVVendor:  "other",
				ProxyMode:     ProxyModeSOCKS5,
				ProxyAddress:  socksProxy.addr,
				ProxyUsername: "suser",
				ProxyPassword: "spass",
			},
		},
		{
			id: "acct-direct",
			creds: credentials.Credentials{
				WebDAVURL:    ws.server.URL,
				WebDAVUser:   "alice",
				WebDAVPass:   "secret-pass",
				WebDAVVendor: "other",
				ProxyMode:    ProxyModeDirect,
			},
		},
		{
			id: "acct-bad-http-auth",
			creds: credentials.Credentials{
				WebDAVURL:     ws.server.URL,
				WebDAVUser:    "alice",
				WebDAVPass:    "secret-pass",
				WebDAVVendor:  "other",
				ProxyMode:     ProxyModeHTTP,
				ProxyAddress:  httpProxy.addr,
				ProxyUsername: "huser",
				ProxyPassword: "wrong-password",
			},
		},
	}

	for _, a := range accounts {
		if err := vault.Set("cred-"+a.id, a.creds); err != nil {
			t.Fatalf("vault.Set(%s): %v", a.id, err)
		}
	}

	mgr, err := NewManager(ManagerOptions{
		Credentials:     vault,
		LowLevelRetries: 1,
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	verifyRoundTrip := func(accountID, fileName, payload string) {
		t.Helper()
		acct := state.Account{
			ID:            accountID,
			Provider:      "webdav",
			CredentialKey: "cred-" + accountID,
		}
		st, err := mgr.StoreFor(ctx, acct, state.Mapping{ID: "map-" + accountID, AccountID: accountID})
		if err != nil {
			t.Fatalf("StoreFor(%s): %v", accountID, err)
		}
		if _, err := st.Upload(ctx, fileName, strings.NewReader(payload), int64(len(payload)), time.Now(), nil); err != nil {
			t.Fatalf("Upload(%s, %s): %v", accountID, fileName, err)
		}
		var buf bytes.Buffer
		if _, err := st.Download(ctx, fileName, &buf, nil); err != nil {
			t.Fatalf("Download(%s, %s): %v", accountID, fileName, err)
		}
		if buf.String() != payload {
			t.Fatalf("Download(%s) payload mismatch: got %q, want %q", accountID, buf.String(), payload)
		}
	}

	httpProxy.hits.Store(0)
	socksProxy.hits.Store(0)
	verifyRoundTrip("acct-http", "from-http.txt", "via-http-proxy")
	if httpProxy.hits.Load() == 0 || socksProxy.hits.Load() != 0 {
		t.Fatalf("acct-http routing mismatch: httpHits=%d socksHits=%d", httpProxy.hits.Load(), socksProxy.hits.Load())
	}

	httpProxy.hits.Store(0)
	socksProxy.hits.Store(0)
	verifyRoundTrip("acct-socks", "from-socks.txt", "via-socks5-proxy")
	if socksProxy.hits.Load() == 0 || httpProxy.hits.Load() != 0 {
		t.Fatalf("acct-socks routing mismatch: socksHits=%d httpHits=%d", socksProxy.hits.Load(), httpProxy.hits.Load())
	}

	httpProxy.hits.Store(0)
	socksProxy.hits.Store(0)
	verifyRoundTrip("acct-direct", "from-direct.txt", "via-direct")
	if httpProxy.hits.Load() != 0 || socksProxy.hits.Load() != 0 {
		t.Fatalf("acct-direct leaked through proxy: httpHits=%d socksHits=%d", httpProxy.hits.Load(), socksProxy.hits.Load())
	}

	// Verify wrong proxy credentials fail instead of falling back to direct.
	badAcct := state.Account{
		ID:            "acct-bad-http-auth",
		Provider:      "webdav",
		CredentialKey: "cred-acct-bad-http-auth",
	}
	stBad, badErr := mgr.StoreFor(ctx, badAcct, state.Mapping{ID: "map-bad", AccountID: badAcct.ID})
	if badErr == nil {
		_, badErr = stBad.(backend.DirLister).ListDir(ctx, "")
	}
	if badErr == nil {
		t.Fatalf("expected proxy auth failure for wrong proxy password, got nil")
	}

	// Dynamically switch acct-socks to direct and invalidate cached store.
	if err := vault.Set("cred-acct-socks", credentials.Credentials{
		WebDAVURL:    ws.server.URL,
		WebDAVUser:   "alice",
		WebDAVPass:   "secret-pass",
		WebDAVVendor: "other",
		ProxyMode:    ProxyModeDirect,
	}); err != nil {
		t.Fatalf("vault.Set(direct update): %v", err)
	}
	mgr.InvalidateAccount("acct-socks")

	httpProxy.hits.Store(0)
	socksProxy.hits.Store(0)
	verifyRoundTrip("acct-socks", "after-switch.txt", "now-direct")
	if httpProxy.hits.Load() != 0 || socksProxy.hits.Load() != 0 {
		t.Fatalf("switched direct account still hit proxy: httpHits=%d socksHits=%d", httpProxy.hits.Load(), socksProxy.hits.Load())
	}
}

func TestOAuthService_UsesAccountProxyAndDirectIgnoresEnv(t *testing.T) {
	// Intentional use of t.Setenv (no t.Parallel) to verify Direct mode ignores process proxy env.
	t.Setenv("HTTP_PROXY", "http://127.0.0.1:1")
	t.Setenv("HTTPS_PROXY", "http://127.0.0.1:1")
	t.Setenv("ALL_PROXY", "socks5://127.0.0.1:1")

	tokenSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"access_token":"tok-1","refresh_token":"ref-1","token_type":"Bearer","expires_in":3600}`))
	}))
	defer tokenSrv.Close()

	httpProxy := startTestHTTPProxy(t, "oa-h", "oa-hp")
	socksProxy := startTestSOCKS5Proxy(t, "oa-s", "oa-sp")

	vault, _, rcloneConfPath := openTestVault(t)
	defer assertNoRcloneConf(t, rcloneConfPath)
	svc := NewOAuthService(vault)

	if _, err := svc.StartOAuth(context.Background(), StartOAuthRequest{
		AccountKey: "bad",
		Provider:   "gdrive",
		ClientID:   "cid",
		Headless:   true,
		Proxy:      ProxyConfig{Mode: ProxyModeSOCKS5, Address: "bad-no-port"},
	}); !errors.Is(err, ErrInvalidProxy) {
		t.Fatalf("expected ErrInvalidProxy from StartOAuth, got %v", err)
	}

	runFlow := func(key string, proxy ProxyConfig) credentials.Credentials {
		t.Helper()
		sess, err := svc.StartOAuth(context.Background(), StartOAuthRequest{
			AccountKey:   key,
			Provider:     "gdrive",
			ClientID:     "cid",
			ClientSecret: "csec",
			AuthURL:      tokenSrv.URL + "/auth",
			TokenURL:     tokenSrv.URL + "/token",
			Headless:     true,
			Proxy:        proxy,
		})
		if err != nil {
			t.Fatalf("StartOAuth(%s): %v", key, err)
		}
		cb := sess.RedirectURL + "?code=auth-code&state=" + url.QueryEscape(sess.State)
		creds, err := svc.CompleteOAuth(context.Background(), CompleteOAuthRequest{
			SessionID:         sess.SessionID,
			CodeOrCallbackURL: cb,
		})
		if err != nil {
			t.Fatalf("CompleteOAuth(%s): %v", key, err)
		}
		return creds
	}

	httpProxy.hits.Store(0)
	socksProxy.hits.Store(0)
	directCreds := runFlow("oauth-direct", ProxyConfig{Mode: ProxyModeDirect})
	if httpProxy.hits.Load() != 0 || socksProxy.hits.Load() != 0 {
		t.Fatalf("direct OAuth hit test proxy: http=%d socks=%d", httpProxy.hits.Load(), socksProxy.hits.Load())
	}
	if directCreds.ProxyMode != ProxyModeDirect {
		t.Fatalf("expected ProxyModeDirect saved, got %q", directCreds.ProxyMode)
	}

	httpProxy.hits.Store(0)
	socksProxy.hits.Store(0)
	httpCreds := runFlow("oauth-http", ProxyConfig{
		Mode:     ProxyModeHTTP,
		Address:  httpProxy.addr,
		Username: "oa-h",
		Password: "oa-hp",
	})
	if httpProxy.hits.Load() == 0 || socksProxy.hits.Load() != 0 {
		t.Fatalf("http OAuth routing mismatch: http=%d socks=%d", httpProxy.hits.Load(), socksProxy.hits.Load())
	}
	if httpCreds.ProxyMode != ProxyModeHTTP || httpCreds.ProxyAddress != httpProxy.addr || httpCreds.ProxyPassword != "oa-hp" {
		t.Fatalf("http OAuth proxy metadata not persisted cleanly: %+v", httpCreds)
	}

	httpProxy.hits.Store(0)
	socksProxy.hits.Store(0)
	socksCreds := runFlow("oauth-socks", ProxyConfig{
		Mode:     ProxyModeSOCKS5,
		Address:  socksProxy.addr,
		Username: "oa-s",
		Password: "oa-sp",
	})
	if socksProxy.hits.Load() == 0 || httpProxy.hits.Load() != 0 {
		t.Fatalf("socks5 OAuth routing mismatch: socks=%d http=%d", socksProxy.hits.Load(), httpProxy.hits.Load())
	}
	if socksCreds.ProxyMode != ProxyModeSOCKS5 || socksCreds.ProxyAddress != socksProxy.addr || socksCreds.ProxyPassword != "oa-sp" {
		t.Fatalf("socks5 OAuth proxy metadata not persisted cleanly: %+v", socksCreds)
	}
}
