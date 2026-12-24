package rcloneadapter

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"insync-alt/internal/backend"
	"insync-alt/internal/backend/credentials"

	webdavapi "github.com/rclone/rclone/backend/webdav/api"
	rclonefs "github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/config/configmap"
	"github.com/rclone/rclone/fs/config/obscure"
	"github.com/rclone/rclone/fs/fserrors"
	"github.com/rclone/rclone/lib/oauthutil"
	"github.com/rclone/rclone/lib/pacer"
	"golang.org/x/oauth2"
	"google.golang.org/api/googleapi"
)

func TestRegisteredDrivers_OnlyFour(t *testing.T) {
	for _, name := range []string{"drive", "onedrive", "dropbox", "webdav"} {
		ri, err := rclonefs.Find(name)
		if err != nil {
			t.Fatalf("fs.Find(%q) failed: %v", name, err)
		}
		if ri.Name != name {
			t.Fatalf("fs.Find(%q) returned RegInfo.Name = %q", name, ri.Name)
		}
	}

	for _, disallowed := range []string{"s3", "local"} {
		if ri, err := rclonefs.Find(disallowed); err == nil {
			t.Fatalf("fs.Find(%q) unexpectedly succeeded: %+v", disallowed, ri)
		}
	}
}

func TestNormalizeProvider(t *testing.T) {
	tests := []struct {
		input   string
		want    string
		wantErr bool
	}{
		{input: "gdrive", want: "drive"},
		{input: "drive", want: "drive"},
		{input: " GDrive ", want: "drive"},
		{input: "onedrive", want: "onedrive"},
		{input: "OneDrive", want: "onedrive"},
		{input: "dropbox", want: "dropbox"},
		{input: "webdav", want: "webdav"},
		{input: "s3", wantErr: true},
		{input: "local", wantErr: true},
		{input: "", wantErr: true},
	}

	for _, tc := range tests {
		got, err := NormalizeProvider(tc.input)
		if tc.wantErr {
			if err == nil {
				t.Errorf("NormalizeProvider(%q) expected error, got %q", tc.input, got)
			}
			continue
		}
		if err != nil {
			t.Errorf("NormalizeProvider(%q) unexpected error: %v", tc.input, err)
			continue
		}
		if got != tc.want {
			t.Errorf("NormalizeProvider(%q) = %q, want %q", tc.input, got, tc.want)
		}
	}
}

func TestBuildConfigValues(t *testing.T) {
	t.Run("drive forces skip_gdocs and maps team_drive and oauth fields", func(t *testing.T) {
		creds := credentials.Credentials{
			TokenJSON:    `{"access_token":"tok","refresh_token":"ref"}`,
			ClientID:     "cid",
			ClientSecret: "csec",
			AuthURL:      "https://auth.example.test",
			TokenURL:     "https://token.example.test",
		}
		cfg, err := BuildConfigValues("drive", creds, "0ATeamDriveID", "")
		if err != nil {
			t.Fatalf("BuildConfigValues(drive) error: %v", err)
		}
		want := map[string]string{
			"skip_gdocs":    "true",
			"team_drive":    "0ATeamDriveID",
			"token":         creds.TokenJSON,
			"client_id":     creds.ClientID,
			"client_secret": creds.ClientSecret,
			"auth_url":      creds.AuthURL,
			"token_url":     creds.TokenURL,
		}
		assertMapEqual(t, cfg, want)

		cfgNoTeam, err := BuildConfigValues("drive", credentials.Credentials{TokenJSON: creds.TokenJSON}, "", "")
		if err != nil {
			t.Fatalf("BuildConfigValues(drive no team) error: %v", err)
		}
		if cfgNoTeam["skip_gdocs"] != "true" {
			t.Fatalf("expected skip_gdocs=true, got %q", cfgNoTeam["skip_gdocs"])
		}
		if _, exists := cfgNoTeam["team_drive"]; exists {
			t.Fatalf("did not expect team_drive when remoteDriveID is empty: %+v", cfgNoTeam)
		}
	})

	t.Run("onedrive maps drive_id drive_type region tenant and oauth fields", func(t *testing.T) {
		creds := credentials.Credentials{
			TokenJSON:    `{"access_token":"od-tok"}`,
			ClientID:     "od-cid",
			ClientSecret: "od-sec",
			AuthURL:      "https://od-auth.example.test",
			TokenURL:     "https://od-token.example.test",
			Region:       "us",
			Tenant:       "tenant-123",
		}
		cfg, err := BuildConfigValues("onedrive", creds, "drv-999", "business")
		if err != nil {
			t.Fatalf("BuildConfigValues(onedrive) error: %v", err)
		}
		want := map[string]string{
			"token":         creds.TokenJSON,
			"client_id":     creds.ClientID,
			"client_secret": creds.ClientSecret,
			"auth_url":      creds.AuthURL,
			"token_url":     creds.TokenURL,
			"drive_id":      "drv-999",
			"drive_type":    "business",
			"region":        "us",
			"tenant":        "tenant-123",
		}
		assertMapEqual(t, cfg, want)
	})

	t.Run("dropbox maps token and BYOCID oauth fields", func(t *testing.T) {
		creds := credentials.Credentials{
			TokenJSON:    `{"access_token":"dbx-tok"}`,
			ClientID:     "dbx-cid",
			ClientSecret: "dbx-sec",
			AuthURL:      "https://dbx-auth.example.test",
			TokenURL:     "https://dbx-token.example.test",
		}
		cfg, err := BuildConfigValues("dropbox", creds, "", "")
		if err != nil {
			t.Fatalf("BuildConfigValues(dropbox) error: %v", err)
		}
		want := map[string]string{
			"token":         creds.TokenJSON,
			"client_id":     creds.ClientID,
			"client_secret": creds.ClientSecret,
			"auth_url":      creds.AuthURL,
			"token_url":     creds.TokenURL,
		}
		assertMapEqual(t, cfg, want)
	})

	t.Run("webdav defaults vendor other and obscures pass", func(t *testing.T) {
		plainPass := "super-secret-dav-pass"
		creds := credentials.Credentials{
			WebDAVURL:         "https://dav.example.test/remote.php/webdav",
			WebDAVUser:        "alice",
			WebDAVPass:        plainPass,
			WebDAVBearerToken: "bearer-xyz",
		}
		cfg, err := BuildConfigValues("webdav", creds, "", "")
		if err != nil {
			t.Fatalf("BuildConfigValues(webdav) error: %v", err)
		}
		if cfg["vendor"] != "other" {
			t.Fatalf("vendor = %q, want %q", cfg["vendor"], "other")
		}
		if cfg["url"] != creds.WebDAVURL {
			t.Fatalf("url = %q, want %q", cfg["url"], creds.WebDAVURL)
		}
		if cfg["user"] != creds.WebDAVUser {
			t.Fatalf("user = %q, want %q", cfg["user"], creds.WebDAVUser)
		}
		if cfg["bearer_token"] != creds.WebDAVBearerToken {
			t.Fatalf("bearer_token = %q, want %q", cfg["bearer_token"], creds.WebDAVBearerToken)
		}
		if cfg["pass"] == "" || cfg["pass"] == plainPass {
			t.Fatalf("expected obscured password distinct from plaintext, got %q", cfg["pass"])
		}
		revealed, err := obscure.Reveal(cfg["pass"])
		if err != nil {
			t.Fatalf("obscure.Reveal failed: %v", err)
		}
		if revealed != plainPass {
			t.Fatalf("revealed password = %q, want %q", revealed, plainPass)
		}

		creds.WebDAVVendor = "nextcloud"
		creds.WebDAVPass = ""
		creds.WebDAVBearerToken = ""
		cfgCustom, err := BuildConfigValues("webdav", creds, "", "")
		if err != nil {
			t.Fatalf("BuildConfigValues(webdav nextcloud) error: %v", err)
		}
		if cfgCustom["vendor"] != "nextcloud" {
			t.Fatalf("vendor = %q, want %q", cfgCustom["vendor"], "nextcloud")
		}
		if _, exists := cfgCustom["pass"]; exists {
			t.Fatalf("did not expect pass when WebDAVPass is empty")
		}
	})

	t.Run("rejects unsupported provider and missing webdav url", func(t *testing.T) {
		if _, err := BuildConfigValues("s3", credentials.Credentials{}, "", ""); err == nil {
			t.Fatalf("expected error for unsupported provider")
		}
		if _, err := BuildConfigValues("webdav", credentials.Credentials{WebDAVUser: "alice"}, "", ""); err == nil {
			t.Fatalf("expected error for missing webdav url")
		}
	})
}

func TestMemoryConfigMap_TokenCallbackAndIsolation(t *testing.T) {
	cfgRoot := t.TempDir()
	rcloneConfPath := filepath.Join(cfgRoot, "rclone.conf")
	t.Setenv("HOME", cfgRoot)
	t.Setenv("XDG_CONFIG_HOME", cfgRoot)
	t.Setenv("RCLONE_CONFIG", rcloneConfPath)

	var _ configmap.Mapper = (*MemoryConfigMap)(nil)

	initial := map[string]string{
		"token": `{"access_token":"old"}`,
		"scope": "drive",
	}
	var seen []string
	var persistErr error
	var mu sync.Mutex

	cm := NewMemoryConfigMap(initial, func(tokenJSON string) error {
		mu.Lock()
		defer mu.Unlock()
		seen = append(seen, tokenJSON)
		return persistErr
	})

	// Mutating caller's initial map must not affect MemoryConfigMap.
	initial["scope"] = "mutated"
	if got, ok := cm.Get("scope"); !ok || got != "drive" {
		t.Fatalf("initial map mutation leaked: got (%q, %v)", got, ok)
	}

	// Mutating Snapshot must not affect MemoryConfigMap.
	snap := cm.Snapshot()
	snap["scope"] = "snap-mutated"
	if got, _ := cm.Get("scope"); got != "drive" {
		t.Fatalf("Snapshot mutation leaked: got %q", got)
	}

	// Writing unchanged token must not trigger callback.
	cm.Set("token", `{"access_token":"old"}`)
	// Writing non-token key must not trigger callback.
	cm.Set("other", "value")
	mu.Lock()
	if len(seen) != 0 {
		mu.Unlock()
		t.Fatalf("expected no token callback calls, got %v", seen)
	}
	mu.Unlock()

	// Writing changed token invokes callback immediately.
	cm.Set("token", `{"access_token":"new-1"}`)
	mu.Lock()
	if !slices.Equal(seen, []string{`{"access_token":"new-1"}`}) {
		mu.Unlock()
		t.Fatalf("unexpected callback sequence: %v", seen)
	}
	mu.Unlock()
	if err := cm.LastPersistError(); err != nil {
		t.Fatalf("unexpected LastPersistError: %v", err)
	}

	// Callback failure records error without echoing tokenJSON.
	secretToken := `{"access_token":"super-secret-new-token-value"}`
	sentinel := errors.New("vault disk full")
	mu.Lock()
	persistErr = sentinel
	mu.Unlock()
	cm.Set("token", secretToken)
	lastErr := cm.LastPersistError()
	if lastErr == nil {
		t.Fatalf("expected LastPersistError to be set")
	}
	if !errors.Is(lastErr, sentinel) {
		t.Fatalf("expected errors.Is(lastErr, sentinel), got %v", lastErr)
	}
	if strings.Contains(lastErr.Error(), "super-secret-new-token-value") || strings.Contains(lastErr.Error(), secretToken) {
		t.Fatalf("LastPersistError leaked secret token: %v", lastErr)
	}

	// Recovery clears LastPersistError.
	mu.Lock()
	persistErr = nil
	mu.Unlock()
	cm.Set("token", `{"access_token":"new-2"}`)
	if err := cm.LastPersistError(); err != nil {
		t.Fatalf("expected LastPersistError cleared after successful persist, got %v", err)
	}

	// Concurrent token writes are serialized in map-update order, and reads do not block on callback I/O.
	firstEntered := make(chan struct{})
	releaseFirst := make(chan struct{})
	var orderedMu sync.Mutex
	var ordered []string
	var callNum atomic.Int32

	serialCM := NewMemoryConfigMap(map[string]string{"token": "t0"}, func(tokenJSON string) error {
		n := callNum.Add(1)
		if n == 1 {
			close(firstEntered)
			<-releaseFirst
		}
		orderedMu.Lock()
		ordered = append(ordered, tokenJSON)
		orderedMu.Unlock()
		return nil
	})

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		serialCM.Set("token", "t1")
	}()
	<-firstEntered

	// Get and LastPersistError must return immediately while t1's callback is blocked.
	if got, ok := serialCM.Get("token"); !ok || got != "t1" {
		t.Fatalf("Get while callback blocked returned (%q, %v), want (\"t1\", true)", got, ok)
	}
	if err := serialCM.LastPersistError(); err != nil {
		t.Fatalf("LastPersistError while callback blocked returned %v", err)
	}

	secondDone := make(chan struct{})
	go func() {
		defer close(secondDone)
		serialCM.Set("token", "t2")
	}()

	select {
	case <-secondDone:
		t.Fatalf("second Set(\"token\") completed before first callback finished")
	case <-time.After(30 * time.Millisecond):
	}

	close(releaseFirst)
	wg.Wait()
	<-secondDone

	orderedMu.Lock()
	if !slices.Equal(ordered, []string{"t1", "t2"}) {
		t.Fatalf("callback order = %v, want [t1 t2]", ordered)
	}
	orderedMu.Unlock()
	if got, _ := serialCM.Get("token"); got != "t2" {
		t.Fatalf("final token = %q, want %q", got, "t2")
	}

	// Concurrent mixed Get/Set stress.
	raceCM := NewMemoryConfigMap(map[string]string{"token": "init"}, func(tokenJSON string) error {
		return nil
	})
	var stressWG sync.WaitGroup
	for g := 0; g < 8; g++ {
		stressWG.Add(1)
		go func(id int) {
			defer stressWG.Done()
			for i := 0; i < 50; i++ {
				raceCM.Set("token", fmt.Sprintf("tok-%d-%d", id, i))
				raceCM.Set(fmt.Sprintf("k-%d", id), fmt.Sprintf("v-%d", i))
				_, _ = raceCM.Get("token")
				_ = raceCM.Snapshot()
				_ = raceCM.LastPersistError()
			}
		}(g)
	}
	stressWG.Wait()

	// Verify no rclone.conf was created anywhere under the isolated config dir.
	if _, err := os.Stat(rcloneConfPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("rclone.conf should not exist at %q, stat err: %v", rcloneConfPath, err)
	}
	if err := filepath.WalkDir(cfgRoot, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() && strings.Contains(strings.ToLower(d.Name()), "rclone") {
			return fmt.Errorf("unexpected rclone config file created: %s", path)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestMemoryConfigMap_WithRcloneOAuthTokenSourceRefresh(t *testing.T) {
	cfgRoot := t.TempDir()
	rcloneConfPath := filepath.Join(cfgRoot, "rclone.conf")
	t.Setenv("HOME", cfgRoot)
	t.Setenv("XDG_CONFIG_HOME", cfgRoot)
	t.Setenv("RCLONE_CONFIG", rcloneConfPath)

	rawKey := bytes.Repeat([]byte{0x42}, 32)
	t.Setenv("INSYNC_ALT_MASTER_KEY", base64.StdEncoding.EncodeToString(rawKey))
	keyProvider := credentials.NewEnvKeyProvider("INSYNC_ALT_MASTER_KEY", nil)
	vaultPath := filepath.Join(cfgRoot, "credentials.enc")
	vault, err := credentials.OpenVault(vaultPath, keyProvider)
	if err != nil {
		t.Fatalf("OpenVault failed: %v", err)
	}

	const (
		accountKey       = "acct-drive-1"
		oldAccessToken   = "expired-access-token-123"
		oldRefreshToken  = "initial-refresh-token-456"
		newAccessToken   = "refreshed-access-token-789"
		newRefreshToken  = "rotated-refresh-token-012"
		testClientID     = "byo-client-id"
		testClientSecret = "byo-client-secret-value"
	)

	var gotGrantType, gotRefreshToken, gotAuthHeader atomic.Value
	tokenSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseForm(); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		gotGrantType.Store(r.FormValue("grant_type"))
		gotRefreshToken.Store(r.FormValue("refresh_token"))
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"access_token":  newAccessToken,
			"refresh_token": newRefreshToken,
			"token_type":    "Bearer",
			"expires_in":    3600,
		})
	}))
	defer tokenSrv.Close()

	apiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuthHeader.Store(r.Header.Get("Authorization"))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	}))
	defer apiSrv.Close()

	expiredTokJSON, err := json.Marshal(&oauth2.Token{
		AccessToken:  oldAccessToken,
		RefreshToken: oldRefreshToken,
		TokenType:    "Bearer",
		Expiry:       time.Now().Add(-time.Hour),
	})
	if err != nil {
		t.Fatalf("marshal expired token: %v", err)
	}

	initialCreds := credentials.Credentials{
		TokenJSON:    string(expiredTokJSON),
		ClientID:     testClientID,
		ClientSecret: testClientSecret,
		TokenURL:     tokenSrv.URL + "/token",
	}
	if err := vault.Set(accountKey, initialCreds); err != nil {
		t.Fatalf("vault.Set initial creds: %v", err)
	}

	cfgValues, err := BuildConfigValues("drive", initialCreds, "", "")
	if err != nil {
		t.Fatalf("BuildConfigValues failed: %v", err)
	}

	cm := NewMemoryConfigMap(cfgValues, func(tokenJSON string) error {
		cur, err := vault.Get(accountKey)
		if err != nil {
			return err
		}
		cur.TokenJSON = tokenJSON
		return vault.Set(accountKey, cur)
	})

	oauthCfg := &oauthutil.Config{
		AuthURL:  tokenSrv.URL + "/auth",
		TokenURL: tokenSrv.URL + "/token",
	}
	client, _, err := oauthutil.NewClientWithBaseClient(context.Background(), "test-remote", cm, oauthCfg, tokenSrv.Client())
	if err != nil {
		t.Fatalf("oauthutil.NewClientWithBaseClient failed: %v", err)
	}

	resp, err := client.Get(apiSrv.URL)
	if err != nil {
		t.Fatalf("client.Get failed: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("API status = %d, want 200", resp.StatusCode)
	}
	if err := cm.LastPersistError(); err != nil {
		t.Fatalf("unexpected LastPersistError: %v", err)
	}

	if gt, _ := gotGrantType.Load().(string); gt != "refresh_token" {
		t.Fatalf("token endpoint grant_type = %q, want %q", gt, "refresh_token")
	}
	if rt, _ := gotRefreshToken.Load().(string); rt != oldRefreshToken {
		t.Fatalf("token endpoint refresh_token = %q, want %q", rt, oldRefreshToken)
	}
	if auth, _ := gotAuthHeader.Load().(string); auth != "Bearer "+newAccessToken {
		t.Fatalf("API Authorization = %q, want %q", auth, "Bearer "+newAccessToken)
	}

	reopened, err := credentials.OpenVault(vaultPath, keyProvider)
	if err != nil {
		t.Fatalf("reopen OpenVault failed: %v", err)
	}
	reloadedCreds, err := reopened.Get(accountKey)
	if err != nil {
		t.Fatalf("reopened.Get failed: %v", err)
	}
	var reloadedTok oauth2.Token
	if err := json.Unmarshal([]byte(reloadedCreds.TokenJSON), &reloadedTok); err != nil {
		t.Fatalf("unmarshal reloaded token: %v", err)
	}
	if reloadedTok.AccessToken != newAccessToken {
		t.Fatalf("reloaded access_token = %q, want %q", reloadedTok.AccessToken, newAccessToken)
	}
	if reloadedTok.RefreshToken != newRefreshToken {
		t.Fatalf("reloaded refresh_token = %q, want %q", reloadedTok.RefreshToken, newRefreshToken)
	}

	rawVault, err := os.ReadFile(vaultPath)
	if err != nil {
		t.Fatalf("read vault file: %v", err)
	}
	for _, secret := range []string{oldAccessToken, oldRefreshToken, newAccessToken, newRefreshToken, testClientSecret} {
		if bytes.Contains(rawVault, []byte(secret)) {
			t.Fatalf("vault file contains plaintext secret %q", secret)
		}
	}
	if _, err := os.Stat(rcloneConfPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("rclone.conf should not exist at %q, stat err: %v", rcloneConfPath, err)
	}
}

func TestMapError_AndParseRetryAfter(t *testing.T) {
	now := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)

	t.Run("parseRetryAfter", func(t *testing.T) {
		tests := []struct {
			header string
			want   time.Duration
		}{
			{header: "", want: 0},
			{header: "   ", want: 0},
			{header: "5", want: 5 * time.Second},
			{header: " 12 ", want: 12 * time.Second},
			{header: "0", want: 0},
			{header: "-3", want: 0},
			{header: now.Add(7 * time.Second).Format(http.TimeFormat), want: 7 * time.Second},
			{header: now.Add(-5 * time.Second).Format(http.TimeFormat), want: 0},
			{header: "not-a-duration", want: 0},
		}
		for _, tc := range tests {
			if got := parseRetryAfter(tc.header, now); got != tc.want {
				t.Errorf("parseRetryAfter(%q) = %s, want %s", tc.header, got, tc.want)
			}
		}
	})

	t.Run("mapError", func(t *testing.T) {
		if got := mapError(nil); got != nil {
			t.Fatalf("mapError(nil) = %v, want nil", got)
		}

		futureHTTPDate := time.Now().UTC().Add(10 * time.Second).Format(http.TimeFormat)

		sentinelTests := []struct {
			name string
			err  error
			want error
		}{
			{name: "context canceled", err: context.Canceled, want: context.Canceled},
			{name: "context deadline", err: context.DeadlineExceeded, want: context.DeadlineExceeded},
			{name: "googleapi 403 normal", err: &googleapi.Error{Code: http.StatusForbidden, Errors: []googleapi.ErrorItem{{Reason: "insufficientPermissions"}}}, want: backend.ErrPermissionDenied},
			{name: "googleapi 401", err: &googleapi.Error{Code: http.StatusUnauthorized}, want: backend.ErrAuthRequired},
			{name: "googleapi 404", err: &googleapi.Error{Code: http.StatusNotFound}, want: backend.ErrNotFound},
			{name: "googleapi 503", err: &googleapi.Error{Code: http.StatusServiceUnavailable}, want: backend.ErrTransient},
			{name: "googleapi 423", err: &googleapi.Error{Code: http.StatusLocked}, want: backend.ErrTransient},
			{name: "googleapi 425", err: &googleapi.Error{Code: http.StatusTooEarly}, want: backend.ErrTransient},
			{name: "googleapi 509", err: &googleapi.Error{Code: 509}, want: backend.ErrTransient},
			{name: "webdav 503", err: &webdavapi.Error{StatusCode: http.StatusServiceUnavailable}, want: backend.ErrTransient},
			{name: "webdav 502", err: &webdavapi.Error{StatusCode: http.StatusBadGateway}, want: backend.ErrTransient},
			{name: "webdav 504", err: &webdavapi.Error{StatusCode: http.StatusGatewayTimeout}, want: backend.ErrTransient},
			{name: "webdav 423", err: &webdavapi.Error{StatusCode: http.StatusLocked}, want: backend.ErrTransient},
			{name: "webdav 425", err: &webdavapi.Error{StatusCode: http.StatusTooEarly}, want: backend.ErrTransient},
			{name: "webdav 509", err: &webdavapi.Error{StatusCode: 509}, want: backend.ErrTransient},
			{name: "webdav 401", err: &webdavapi.Error{StatusCode: http.StatusUnauthorized}, want: backend.ErrAuthRequired},
			{name: "webdav 403", err: &webdavapi.Error{StatusCode: http.StatusForbidden}, want: backend.ErrPermissionDenied},
			{name: "webdav 404", err: &webdavapi.Error{StatusCode: http.StatusNotFound}, want: backend.ErrNotFound},
			{name: "oauth2 400", err: &oauth2.RetrieveError{Response: &http.Response{StatusCode: http.StatusBadRequest}}, want: backend.ErrAuthRequired},
			{name: "oauth2 401", err: &oauth2.RetrieveError{Response: &http.Response{StatusCode: http.StatusUnauthorized}}, want: backend.ErrAuthRequired},
			{name: "oauth2 423", err: &oauth2.RetrieveError{Response: &http.Response{StatusCode: http.StatusLocked}}, want: backend.ErrTransient},
			{name: "oauth2 425", err: &oauth2.RetrieveError{Response: &http.Response{StatusCode: http.StatusTooEarly}}, want: backend.ErrTransient},
			{name: "oauth2 503", err: &oauth2.RetrieveError{Response: &http.Response{StatusCode: http.StatusServiceUnavailable}}, want: backend.ErrTransient},
			{name: "oauth2 509", err: &oauth2.RetrieveError{Response: &http.Response{StatusCode: 509}}, want: backend.ErrTransient},
			{name: "fs object not found", err: rclonefs.ErrorObjectNotFound, want: backend.ErrNotFound},
			{name: "fs dir not found", err: rclonefs.ErrorDirNotFound, want: backend.ErrNotFound},
			{name: "fs permission denied", err: rclonefs.ErrorPermissionDenied, want: backend.ErrPermissionDenied},
			{name: "unexpected EOF", err: io.ErrUnexpectedEOF, want: backend.ErrTransient},
			{name: "fserrors RetryError", err: fserrors.RetryError(errors.New("retry me")), want: backend.ErrTransient},
		}

		for _, tc := range sentinelTests {
			t.Run(tc.name, func(t *testing.T) {
				got := mapError(tc.err)
				if !errors.Is(got, tc.want) {
					t.Fatalf("mapError(%v) = %v, want errors.Is(%v)", tc.err, got, tc.want)
				}
			})
		}

		rateLimitTests := []struct {
			name        string
			err         error
			minDelay    time.Duration
			maxDelay    time.Duration
			expectExact time.Duration
		}{
			{
				name:     "fserrors ErrorRetryAfter",
				err:      fserrors.NewErrorRetryAfter(3 * time.Second),
				minDelay: 1 * time.Second,
				maxDelay: 4 * time.Second,
			},
			{
				name:        "pacer RetryAfterError",
				err:         pacer.RetryAfterError(errors.New("throttled"), 4*time.Second),
				expectExact: 4 * time.Second,
			},
			{
				name:        "pacer RetryAfterError negative clamped to zero",
				err:         pacer.RetryAfterError(errors.New("throttled"), -2*time.Second),
				expectExact: 0,
			},
			{
				name: "googleapi 429 integer Retry-After",
				err: &googleapi.Error{
					Code:   http.StatusTooManyRequests,
					Header: http.Header{"Retry-After": []string{"5"}},
				},
				expectExact: 5 * time.Second,
			},
			{
				name: "googleapi 429 HTTP-date Retry-After",
				err: &googleapi.Error{
					Code:   http.StatusTooManyRequests,
					Header: http.Header{"Retry-After": []string{futureHTTPDate}},
				},
				minDelay: 5 * time.Second,
				maxDelay: 11 * time.Second,
			},
			{
				name: "googleapi 403 rateLimitExceeded",
				err: &googleapi.Error{
					Code:   http.StatusForbidden,
					Header: http.Header{"Retry-After": []string{"4"}},
					Errors: []googleapi.ErrorItem{{Reason: "rateLimitExceeded"}},
				},
				expectExact: 4 * time.Second,
			},
			{
				name: "googleapi 403 userRateLimitExceeded",
				err: &googleapi.Error{
					Code:   http.StatusForbidden,
					Errors: []googleapi.ErrorItem{{Reason: "userRateLimitExceeded"}},
				},
				expectExact: 0,
			},
			{
				name:        "webdav 429",
				err:         &webdavapi.Error{StatusCode: http.StatusTooManyRequests},
				expectExact: 0,
			},
		}

		for _, tc := range rateLimitTests {
			t.Run(tc.name, func(t *testing.T) {
				got := mapError(tc.err)
				var rl *backend.ErrRateLimit
				if !errors.As(got, &rl) {
					t.Fatalf("mapError(%v) = %T (%v), want *backend.ErrRateLimit", tc.err, got, got)
				}
				if tc.minDelay > 0 || tc.maxDelay > 0 {
					if rl.RetryAfter < tc.minDelay || rl.RetryAfter > tc.maxDelay {
						t.Fatalf("RetryAfter = %s, want within [%s, %s]", rl.RetryAfter, tc.minDelay, tc.maxDelay)
					}
				} else if rl.RetryAfter != tc.expectExact {
					t.Fatalf("RetryAfter = %s, want %s", rl.RetryAfter, tc.expectExact)
				}
			})
		}

		unmapped := errors.New("some unrelated failure")
		if got := mapError(unmapped); !errors.Is(got, unmapped) {
			t.Fatalf("mapError(unmapped) = %v, want %v", got, unmapped)
		}
	})
}

func assertMapEqual(t *testing.T, got, want map[string]string) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("map length mismatch:\ngot:  %v\nwant: %v", got, want)
	}
	for k, wv := range want {
		if gv, ok := got[k]; !ok || gv != wv {
			t.Fatalf("key %q: got (%q, %v), want (%q, true)", k, gv, ok, wv)
		}
	}
}
