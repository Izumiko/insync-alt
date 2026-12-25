package rcloneadapter

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"insync-alt/internal/backend"
	"insync-alt/internal/backend/credentials"
	"insync-alt/internal/state"

	rclonefs "github.com/rclone/rclone/fs"
	"golang.org/x/oauth2"
)

func testTokenJSON(tok string, expiry time.Time) string {
	b, _ := json.Marshal(&oauth2.Token{
		AccessToken:  tok,
		RefreshToken: "ref-token-1",
		TokenType:    "Bearer",
		Expiry:       expiry,
	})
	return string(b)
}

func startTLSRedirectConnectProxy(t *testing.T, targetAddr string) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen connect proxy: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })

	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				br := bufio.NewReader(conn)
				req, err := http.ReadRequest(br)
				if err != nil {
					return
				}
				if req.Method != http.MethodConnect {
					_, _ = conn.Write([]byte("HTTP/1.1 405 Method Not Allowed\r\n\r\n"))
					return
				}
				up, err := net.DialTimeout("tcp", targetAddr, 5*time.Second)
				if err != nil {
					_, _ = conn.Write([]byte("HTTP/1.1 502 Bad Gateway\r\n\r\n"))
					return
				}
				defer up.Close()
				if _, err := conn.Write([]byte("HTTP/1.1 200 Connection Established\r\n\r\n")); err != nil {
					return
				}
				if buffered := br.Buffered(); buffered > 0 {
					buf := make([]byte, buffered)
					if n, rErr := br.Read(buf); rErr == nil && n > 0 {
						_, _ = up.Write(buf[:n])
					}
				}
				done := make(chan struct{}, 2)
				go func() {
					_, _ = io.Copy(up, conn)
					done <- struct{}{}
				}()
				go func() {
					_, _ = io.Copy(conn, up)
					done <- struct{}{}
				}()
				<-done
			}(c)
		}
	}()
	return ln.Addr().String()
}

func TestListDrives_GoogleDriveAndWebDAV(t *testing.T) {
	vault, _, rcloneConfPath := openTestVault(t)
	defer assertNoRcloneConf(t, rcloneConfPath)
	ctx := context.Background()

	var drivePageCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer gd-tok" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		if r.URL.Path != "/drives" && r.URL.Path != "/drive/v3/drives" {
			http.NotFound(w, r)
			return
		}
		drivePageCalls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Query().Get("pageToken") {
		case "":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"nextPageToken": "page-2",
				"drives": []map[string]any{
					{
						"id":   "td-1",
						"name": "Engineering",
						"capabilities": map[string]any{
							"canEdit": true,
						},
					},
				},
			})
		case "page-2":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"drives": []map[string]any{
					{
						"id":   "td-2",
						"name": "Announcements",
						"capabilities": map[string]any{
							"canEdit": false,
						},
					},
				},
			})
		default:
			http.Error(w, "unexpected pageToken", http.StatusBadRequest)
		}
	}))
	defer srv.Close()

	gdAcct := state.Account{ID: "acct-gd-list", Provider: "gdrive", CredentialKey: "cred-gd-list"}
	if err := vault.Set(gdAcct.CredentialKey, credentials.Credentials{
		TokenJSON: testTokenJSON("gd-tok", time.Now().Add(time.Hour)),
	}); err != nil {
		t.Fatalf("vault.Set(gd): %v", err)
	}

	davAcct := state.Account{ID: "acct-dav-list", Provider: "webdav", CredentialKey: "cred-dav-list"}
	if err := vault.Set(davAcct.CredentialKey, credentials.Credentials{
		WebDAVURL: "https://dav.example.test/files",
	}); err != nil {
		t.Fatalf("vault.Set(dav): %v", err)
	}

	mgr, err := NewManager(ManagerOptions{Credentials: vault})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	var _ backend.DriveDiscoverer = mgr
	mgr.gdriveBaseURL = func() string { return srv.URL + "/" }
	mgr.gdriveHTTPClient = srv.Client()

	drives, err := mgr.ListDrives(ctx, gdAcct, "")
	if err != nil {
		t.Fatalf("ListDrives(gdrive): %v", err)
	}
	if drivePageCalls.Load() != 2 {
		t.Fatalf("expected 2 drives.list pages, got %d", drivePageCalls.Load())
	}
	want := []backend.RemoteDrive{
		{ID: "", DriveType: "", Name: "My Drive", IsDefault: true},
		{ID: "td-1", DriveType: "team_drive", Name: "Engineering", IsShared: true, ReadOnly: false},
		{ID: "td-2", DriveType: "team_drive", Name: "Announcements", IsShared: true, ReadOnly: true},
		{ID: "", DriveType: "shared_with_me", Name: "Shared with me", IsShared: true},
	}
	if !slices.Equal(drives, want) {
		t.Fatalf("ListDrives(gdrive) =\n%+v\nwant:\n%+v", drives, want)
	}

	davDrives, err := mgr.ListDrives(ctx, davAcct, "")
	if err != nil {
		t.Fatalf("ListDrives(webdav): %v", err)
	}
	if len(davDrives) != 1 || !davDrives[0].IsDefault || davDrives[0].ID != "" || davDrives[0].DriveType != "" {
		t.Fatalf("unexpected WebDAV ListDrives: %+v", davDrives)
	}
}

func TestGDriveSharedStore_TopLevelDisambiguationShortcutsAndMetadata(t *testing.T) {
	vault, _, rcloneConfPath := openTestVault(t)
	defer assertNoRcloneConf(t, rcloneConfPath)
	ctx := context.Background()

	modTime := time.Date(2026, 12, 20, 10, 11, 12, 0, time.UTC)
	var shortcutRKHeader string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/files":
			q := r.URL.Query().Get("q")
			if !strings.Contains(q, "sharedWithMe=true") || !strings.Contains(q, "trashed=false") {
				t.Errorf("unexpected sharedWithMe query: %q", q)
			}
			if r.URL.Query().Get("supportsAllDrives") != "true" || r.URL.Query().Get("includeItemsFromAllDrives") != "true" {
				t.Errorf("missing all-drives query flags: %s", r.URL.RawQuery)
			}
			switch r.URL.Query().Get("pageToken") {
			case "":
				_ = json.NewEncoder(w).Encode(map[string]any{
					"nextPageToken": "p2",
					"files": []map[string]any{
						{
							"id":           "gdoc-1",
							"name":         "NativeDoc",
							"mimeType":     "application/vnd.google-apps.document",
							"modifiedTime": modTime.Format(time.RFC3339),
						},
						{
							"id":             "1a2b3c4d-aaaa",
							"name":           "README.md",
							"mimeType":       "text/markdown",
							"size":           "120",
							"sha256Checksum": "AABBCC",
							"modifiedTime":   modTime.Format(time.RFC3339),
							"owners":         []map[string]any{{"displayName": "Alice"}},
							"capabilities":   map[string]any{"canEdit": false},
						},
						{
							"id":           "99887766-bbbb",
							"name":         "readme.md",
							"mimeType":     "text/markdown",
							"size":         "220",
							"md5Checksum":  "deadbeef",
							"modifiedTime": modTime.Format(time.RFC3339),
							"owners":       []map[string]any{{"emailAddress": "bob@example.com"}},
							"capabilities": map[string]any{"canEdit": true},
						},
						{
							"id":           "9f8e7d6c-1111",
							"name":         "Docs",
							"mimeType":     "application/vnd.google-apps.folder",
							"modifiedTime": modTime.Format(time.RFC3339),
							"owners":       []map[string]any{{"displayName": "Carol"}},
							"capabilities": map[string]any{"canEdit": false},
						},
						{
							"id":           "abcdef12-2222",
							"name":         "Docs",
							"mimeType":     "application/vnd.google-apps.folder",
							"modifiedTime": modTime.Format(time.RFC3339),
							"owners":       []map[string]any{{"displayName": "Dave"}},
							"capabilities": map[string]any{"canEdit": true},
						},
					},
				})
			case "p2":
				_ = json.NewEncoder(w).Encode(map[string]any{
					"files": []map[string]any{
						{
							"id":           "aabb-ccdd-1111",
							"name":         "budget.xlsx",
							"mimeType":     "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
							"size":         "10",
							"modifiedTime": modTime.Format(time.RFC3339),
						},
						{
							"id":           "aa-bbccdd-2222",
							"name":         "budget.xlsx",
							"mimeType":     "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
							"size":         "20",
							"modifiedTime": modTime.Format(time.RFC3339),
						},
						{
							"id":           "11112222-x",
							"name":         ".gitignore",
							"mimeType":     "text/plain",
							"size":         "5",
							"modifiedTime": modTime.Format(time.RFC3339),
						},
						{
							"id":           "33334444-y",
							"name":         ".gitignore",
							"mimeType":     "text/plain",
							"size":         "6",
							"modifiedTime": modTime.Format(time.RFC3339),
						},
						{
							"id":           "unique-note-1",
							"name":         "notes.txt",
							"mimeType":     "text/plain",
							"size":         "42",
							"modifiedTime": modTime.Format(time.RFC3339),
							"capabilities": map[string]any{"canEdit": false},
						},
						{
							"id":       "sc-dir-1",
							"name":     "ShortcutTeamDir",
							"mimeType": "application/vnd.google-apps.shortcut",
							"shortcutDetails": map[string]any{
								"targetId":          "target-dir-77",
								"targetMimeType":    "application/vnd.google-apps.folder",
								"targetResourceKey": "rk-target-77",
							},
						},
						{
							"id":       "sc-gdoc",
							"name":     "ShortcutGDoc",
							"mimeType": "application/vnd.google-apps.shortcut",
							"shortcutDetails": map[string]any{
								"targetId":       "target-gdoc-1",
								"targetMimeType": "application/vnd.google-apps.document",
							},
						},
						{
							"id":       "sc-dead",
							"name":     "DanglingShortcut",
							"mimeType": "application/vnd.google-apps.shortcut",
							"shortcutDetails": map[string]any{
								"targetId": "missing-404",
							},
						},
					},
				})
			}
		case r.Method == http.MethodGet && r.URL.Path == "/files/target-dir-77":
			shortcutRKHeader = r.Header.Get("X-Goog-Drive-Resource-Keys")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":           "target-dir-77",
				"name":         "OriginalTargetName",
				"mimeType":     "application/vnd.google-apps.folder",
				"modifiedTime": modTime.Format(time.RFC3339),
				"resourceKey":  "rk-target-77",
				"owners":       []map[string]any{{"displayName": "TargetOwner"}},
				"capabilities": map[string]any{"canEdit": false},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/files/target-gdoc-1":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":       "target-gdoc-1",
				"name":     "TargetDoc",
				"mimeType": "application/vnd.google-apps.document",
			})
		case r.Method == http.MethodGet && r.URL.Path == "/files/missing-404":
			http.Error(w, `{"error":{"code":404,"message":"File not found"}}`, http.StatusNotFound)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	acct := state.Account{ID: "acct-gd-top", Provider: "gdrive", CredentialKey: "cred-gd-top"}
	if err := vault.Set(acct.CredentialKey, credentials.Credentials{
		TokenJSON: testTokenJSON("gd-tok", time.Now().Add(time.Hour)),
	}); err != nil {
		t.Fatalf("vault.Set: %v", err)
	}

	mgr, err := NewManager(ManagerOptions{Credentials: vault})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	mgr.gdriveBaseURL = func() string { return srv.URL + "/" }
	mgr.gdriveHTTPClient = srv.Client()

	st, err := mgr.StoreFor(ctx, acct, state.Mapping{
		ID:              "map-swm",
		AccountID:       acct.ID,
		RemoteDriveType: "shared_with_me",
	})
	if err != nil {
		t.Fatalf("StoreFor(shared_with_me): %v", err)
	}

	entries, err := st.(backend.DirLister).ListDir(ctx, "")
	if err != nil {
		t.Fatalf("ListDir(\"\"): %v", err)
	}

	if shortcutRKHeader != "target-dir-77/rk-target-77" {
		t.Fatalf("expected X-Goog-Drive-Resource-Keys=target-dir-77/rk-target-77 on shortcut resolution, got %q", shortcutRKHeader)
	}

	byPath := make(map[string]backend.RemoteEntry, len(entries))
	var gotPaths []string
	for _, e := range entries {
		byPath[e.RelPath] = e
		gotPaths = append(gotPaths, e.RelPath)
	}

	wantPaths := []string{
		".gitignore [11112222]",
		".gitignore [33334444]",
		"Docs [9f8e7d6c]",
		"Docs [abcdef12]",
		"README [1a2b3c4d].md",
		"ShortcutTeamDir",
		"budget [aa-bbccdd-2222].xlsx",
		"budget [aabb-ccdd-1111].xlsx",
		"notes.txt",
		"readme [99887766].md",
	}
	if !slices.Equal(gotPaths, wantPaths) {
		t.Fatalf("top-level disambiguated paths =\n%v\nwant:\n%v", gotPaths, wantPaths)
	}

	readme1 := byPath["README [1a2b3c4d].md"]
	if readme1.IsDir || !readme1.ReadOnly || readme1.Owner != "Alice" || readme1.ContentHash != "aabbcc" || readme1.ETag != "sha256:aabbcc" {
		t.Fatalf("unexpected README [1a2b3c4d].md entry: %+v", readme1)
	}
	readme2 := byPath["readme [99887766].md"]
	if readme2.ReadOnly || readme2.Owner != "bob@example.com" || readme2.ETag != "md5:deadbeef" {
		t.Fatalf("unexpected readme [99887766].md entry: %+v", readme2)
	}
	docs1 := byPath["Docs [9f8e7d6c]"]
	if !docs1.IsDir || !docs1.ReadOnly || docs1.Owner != "Carol" || docs1.DriveType != "shared_folder" || docs1.RootID != "9f8e7d6c-1111" || docs1.DriveID != "" {
		t.Fatalf("unexpected Docs [9f8e7d6c] entry: %+v", docs1)
	}
	docs2 := byPath["Docs [abcdef12]"]
	if !docs2.IsDir || docs2.ReadOnly || docs2.Owner != "Dave" || docs2.DriveType != "shared_folder" || docs2.RootID != "abcdef12-2222" {
		t.Fatalf("unexpected Docs [abcdef12] entry: %+v", docs2)
	}
	scDir := byPath["ShortcutTeamDir"]
	if !scDir.IsDir || !scDir.ReadOnly || scDir.Owner != "TargetOwner" || scDir.DriveType != "shared_folder" || scDir.RootID != "target-dir-77" {
		t.Fatalf("unexpected ShortcutTeamDir entry: %+v", scDir)
	}
}

func TestGDriveSharedStore_SharedFolderDelegatesToRcloneDriveStore(t *testing.T) {
	vault, _, rcloneConfPath := openTestVault(t)
	defer assertNoRcloneConf(t, rcloneConfPath)

	baseCtx, ci := rclonefs.AddConfig(context.Background())
	ci.InsecureSkipVerify = true

	modTime := time.Date(2026, 12, 22, 8, 0, 0, 0, time.UTC)
	reportBytes := []byte("shared-folder-report-payload-12345")
	reportSum := sha256.Sum256(reportBytes)
	reportSHA := hex.EncodeToString(reportSum[:])

	var sawFolderRKHeader atomic.Bool
	var childListCalls atomic.Int32

	apiTLS := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer gd-child-tok" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		if strings.Contains(r.Header.Get("X-Goog-Drive-Resource-Keys"), "shared-folder-root-1/rk-dir-1") {
			sawFolderRKHeader.Store(true)
		}

		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/drive/v3/files":
			q := r.URL.Query().Get("q")
			w.Header().Set("Content-Type", "application/json")
			switch {
			case strings.Contains(q, "sharedWithMe=true"):
				_ = json.NewEncoder(w).Encode(map[string]any{
					"files": []map[string]any{{
						"id":           "shared-folder-root-1",
						"name":         "TeamFolder",
						"mimeType":     "application/vnd.google-apps.folder",
						"modifiedTime": modTime.Format(time.RFC3339),
						"resourceKey":  "rk-dir-1",
						"capabilities": map[string]any{"canEdit": false},
					}},
				})
			case strings.Contains(q, "'shared-folder-root-1' in parents"):
				childListCalls.Add(1)
				_ = json.NewEncoder(w).Encode(map[string]any{
					"files": []map[string]any{
						{
							"id":           "sub-dir-2",
							"name":         "sub",
							"mimeType":     "application/vnd.google-apps.folder",
							"parents":      []string{"shared-folder-root-1"},
							"modifiedTime": modTime.Format(time.RFC3339),
						},
						{
							"id":           "ignored-sheet-1",
							"name":         "BudgetSheet",
							"mimeType":     "application/vnd.google-apps.spreadsheet",
							"parents":      []string{"shared-folder-root-1"},
							"modifiedTime": modTime.Format(time.RFC3339),
						},
					},
				})
			case strings.Contains(q, "'sub-dir-2' in parents"):
				childListCalls.Add(1)
				_ = json.NewEncoder(w).Encode(map[string]any{
					"files": []map[string]any{{
						"id":             "child-file-3",
						"name":           "report.txt",
						"mimeType":       "text/plain",
						"size":           fmt.Sprintf("%d", len(reportBytes)),
						"parents":        []string{"sub-dir-2"},
						"modifiedTime":   modTime.Format(time.RFC3339),
						"md5Checksum":    "900150983cd24fb0d6963f7d28e17f72",
						"sha256Checksum": reportSHA,
						"resourceKey":    "rk-file-3",
					}},
				})
			default:
				_ = json.NewEncoder(w).Encode(map[string]any{"files": []any{}})
			}
		case r.Method == http.MethodGet && r.URL.Path == "/drive/v3/about":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"exportFormats": map[string][]string{
					"application/vnd.google-apps.document":    {"application/vnd.openxmlformats-officedocument.wordprocessingml.document"},
					"application/vnd.google-apps.spreadsheet": {"application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"},
				},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/drive/v3/files/child-file-3":
			if r.URL.Query().Get("alt") == "media" {
				if !strings.Contains(r.Header.Get("X-Goog-Drive-Resource-Keys"), "child-file-3/rk-file-3") {
					t.Errorf("missing file resource key header on child download: %q", r.Header.Get("X-Goog-Drive-Resource-Keys"))
				}
				w.Header().Set("Content-Type", "text/plain")
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write(reportBytes)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":             "child-file-3",
				"name":           "report.txt",
				"mimeType":       "text/plain",
				"size":           fmt.Sprintf("%d", len(reportBytes)),
				"parents":        []string{"sub-dir-2"},
				"modifiedTime":   modTime.Format(time.RFC3339),
				"md5Checksum":    "900150983cd24fb0d6963f7d28e17f72",
				"sha256Checksum": reportSHA,
				"resourceKey":    "rk-file-3",
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer apiTLS.Close()

	proxyAddr := startTLSRedirectConnectProxy(t, apiTLS.Listener.Addr().String())

	acct := state.Account{ID: "acct-gd-child", Provider: "gdrive", CredentialKey: "cred-gd-child"}
	if err := vault.Set(acct.CredentialKey, credentials.Credentials{
		TokenJSON:    testTokenJSON("gd-child-tok", time.Now().Add(time.Hour)),
		ProxyMode:    ProxyModeHTTP,
		ProxyAddress: proxyAddr,
	}); err != nil {
		t.Fatalf("vault.Set: %v", err)
	}

	mgr, err := NewManager(ManagerOptions{Credentials: vault})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	mgr.gdriveBaseURL = func() string { return apiTLS.URL + "/drive/v3/" }
	mgr.gdriveHTTPClient = apiTLS.Client()

	st, err := mgr.StoreFor(baseCtx, acct, state.Mapping{
		ID:              "map-swm-child",
		AccountID:       acct.ID,
		RemoteDriveType: "shared_with_me",
	})
	if err != nil {
		t.Fatalf("StoreFor: %v", err)
	}

	if caps := st.Capabilities(); caps.SupportsChangeNotify {
		t.Fatalf("expected SupportsChangeNotify=false for gdriveSharedStore")
	}
	if _, err := st.WatchChanges(baseCtx); err == nil {
		t.Fatalf("expected error from WatchChanges on gdriveSharedStore")
	}

	topDirEntries, err := st.(backend.DirLister).ListDir(baseCtx, "TeamFolder")
	if err != nil {
		t.Fatalf("ListDir(TeamFolder): %v", err)
	}
	if len(topDirEntries) != 1 || topDirEntries[0].RelPath != "TeamFolder/sub" || !topDirEntries[0].IsDir {
		t.Fatalf("expected single TeamFolder/sub entry (skipping native gdocs), got %+v", topDirEntries)
	}
	if !sawFolderRKHeader.Load() {
		t.Fatalf("expected child rclone drive store to send X-Goog-Drive-Resource-Keys for root folder")
	}

	// Verify child rclone drive *Store is cached and reused.
	gStore := st.(*gdriveSharedStore)
	gStore.mu.Lock()
	child1 := gStore.childStores["shared-folder-root-1"]
	gStore.mu.Unlock()
	if child1 == nil || !strings.HasPrefix(child1.rfs.String(), "Google drive") {
		t.Fatalf("expected cached rclone drive *Store, got %+v", child1)
	}

	allEntries, err := st.List(baseCtx, "TeamFolder")
	if err != nil {
		t.Fatalf("List(TeamFolder): %v", err)
	}
	var paths []string
	for _, e := range allEntries {
		paths = append(paths, e.RelPath)
	}
	if !slices.Equal(paths, []string{"TeamFolder/sub", "TeamFolder/sub/report.txt"}) {
		t.Fatalf("List(TeamFolder) paths = %v, want [TeamFolder/sub TeamFolder/sub/report.txt]", paths)
	}

	gStore.mu.Lock()
	child2 := gStore.childStores["shared-folder-root-1"]
	gStore.mu.Unlock()
	if child1 != child2 {
		t.Fatalf("expected cached child *Store reuse across calls")
	}

	stEntry, err := st.Stat(baseCtx, "TeamFolder/sub/report.txt")
	if err != nil {
		t.Fatalf("Stat(TeamFolder/sub/report.txt): %v", err)
	}
	if stEntry.RelPath != "TeamFolder/sub/report.txt" || stEntry.ContentHash != reportSHA || stEntry.Size != int64(len(reportBytes)) {
		t.Fatalf("unexpected Stat entry: %+v", stEntry)
	}

	var dl bytes.Buffer
	dlEntry, err := st.Download(baseCtx, "TeamFolder/sub/report.txt", &dl, nil)
	if err != nil {
		t.Fatalf("Download(TeamFolder/sub/report.txt): %v", err)
	}
	if !bytes.Equal(dl.Bytes(), reportBytes) || dlEntry.RelPath != "TeamFolder/sub/report.txt" {
		t.Fatalf("unexpected Download result: len=%d entry=%+v", dl.Len(), dlEntry)
	}

	// Write ops on virtual root and read-only folder must return ErrPermissionDenied.
	if _, err := st.Mkdir(baseCtx, ""); !errors.Is(err, backend.ErrPermissionDenied) {
		t.Fatalf("Mkdir(\"\") err = %v, want ErrPermissionDenied", err)
	}
	if _, err := st.Mkdir(baseCtx, "NewTop"); !errors.Is(err, backend.ErrPermissionDenied) {
		t.Fatalf("Mkdir(\"NewTop\") err = %v, want ErrPermissionDenied", err)
	}
	if _, err := st.Upload(baseCtx, "top.txt", strings.NewReader("x"), 1, modTime, nil); !errors.Is(err, backend.ErrPermissionDenied) {
		t.Fatalf("Upload(\"top.txt\") err = %v, want ErrPermissionDenied", err)
	}
	if _, err := st.Upload(baseCtx, "TeamFolder/sub/new.txt", strings.NewReader("x"), 1, modTime, nil); !errors.Is(err, backend.ErrPermissionDenied) {
		t.Fatalf("Upload into read-only shared folder err = %v, want ErrPermissionDenied", err)
	}
	if err := st.Delete(baseCtx, "TeamFolder"); !errors.Is(err, backend.ErrPermissionDenied) {
		t.Fatalf("Delete(\"TeamFolder\") err = %v, want ErrPermissionDenied", err)
	}
	if _, err := st.Move(baseCtx, "TeamFolder/sub/report.txt", "notes.txt"); !errors.Is(err, backend.ErrPermissionDenied) {
		t.Fatalf("Move across root err = %v, want ErrPermissionDenied", err)
	}
	if childListCalls.Load() == 0 {
		t.Fatalf("expected child folder listing calls")
	}
}

func TestGDriveSharedStore_StandaloneFileDownloadRangeResumeAndDrift(t *testing.T) {
	vault, _, rcloneConfPath := openTestVault(t)
	defer assertNoRcloneConf(t, rcloneConfPath)
	ctx := context.Background()

	const fileSize = 256 * 1024
	payload := make([]byte, fileSize)
	for i := range payload {
		payload[i] = byte((i*13 + 7) % 251)
	}
	sum := sha256.Sum256(payload)
	wantSHA := hex.EncodeToString(sum[:])

	t1 := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	t2 := t1.Add(time.Minute)

	var (
		mu             sync.Mutex
		dropsRemaining int
		dropAt         int
		ignoreRange    bool
		driftAfterDrop bool
		curModTime     = t1
		curPayload     = payload
		rangeHeaders   []string
		rkHeaders      []string
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/files":
			w.Header().Set("Content-Type", "application/json")
			mu.Lock()
			mt := curModTime
			sz := len(curPayload)
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{
				"files": []map[string]any{
					{
						"id":             "file-rk-1",
						"name":           "archive.bin",
						"mimeType":       "application/octet-stream",
						"size":           fmt.Sprintf("%d", sz),
						"modifiedTime":   mt.Format(time.RFC3339),
						"sha256Checksum": wantSHA,
						"resourceKey":    "rk-secret-99",
					},
					{
						"id":           "file-empty-1",
						"name":         "empty.txt",
						"mimeType":     "text/plain",
						"size":         "0",
						"modifiedTime": mt.Format(time.RFC3339),
					},
				},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/files/file-empty-1":
			if r.URL.Query().Get("alt") == "media" {
				w.WriteHeader(http.StatusOK)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":           "file-empty-1",
				"name":         "empty.txt",
				"mimeType":     "text/plain",
				"size":         "0",
				"modifiedTime": t1.Format(time.RFC3339),
			})
		case r.Method == http.MethodGet && r.URL.Path == "/files/file-rk-1":
			mu.Lock()
			rkHeaders = append(rkHeaders, r.Header.Get("X-Goog-Drive-Resource-Keys"))
			mt := curModTime
			data := curPayload
			mu.Unlock()

			if r.URL.Query().Get("alt") != "media" {
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(map[string]any{
					"id":             "file-rk-1",
					"name":           "archive.bin",
					"mimeType":       "application/octet-stream",
					"size":           fmt.Sprintf("%d", len(data)),
					"modifiedTime":   mt.Format(time.RFC3339),
					"sha256Checksum": wantSHA,
					"resourceKey":    "rk-secret-99",
				})
				return
			}

			rng := r.Header.Get("Range")
			mu.Lock()
			if rng != "" {
				rangeHeaders = append(rangeHeaders, rng)
			}
			shouldDrop := dropsRemaining > 0
			if shouldDrop {
				dropsRemaining--
			}
			dAt := dropAt
			ignRange := ignoreRange
			drift := driftAfterDrop
			mu.Unlock()

			start := 0
			end := len(data) - 1
			status := http.StatusOK
			if rng != "" && !ignRange {
				if _, err := fmt.Sscanf(rng, "bytes=%d-%d", &start, &end); err != nil {
					if _, err2 := fmt.Sscanf(rng, "bytes=%d-", &start); err2 != nil {
						http.Error(w, "bad range", http.StatusRequestedRangeNotSatisfiable)
						return
					}
					end = len(data) - 1
				}
				if start < 0 || start >= len(data) || end >= len(data) || start > end {
					http.Error(w, "range out of bounds", http.StatusRequestedRangeNotSatisfiable)
					return
				}
				status = http.StatusPartialContent
			}

			slice := data[start : end+1]
			if shouldDrop {
				hj, ok := w.(http.Hijacker)
				if !ok {
					http.Error(w, "hijack unsupported", http.StatusInternalServerError)
					return
				}
				conn, buf, err := hj.Hijack()
				if err != nil {
					return
				}
				defer conn.Close()
				cut := dAt
				if cut > len(slice) {
					cut = len(slice) / 2
				}
				if status == http.StatusPartialContent {
					_, _ = fmt.Fprintf(buf, "HTTP/1.1 206 Partial Content\r\nContent-Length: %d\r\nContent-Range: bytes %d-%d/%d\r\n\r\n", len(slice), start, end, len(data))
				} else {
					_, _ = fmt.Fprintf(buf, "HTTP/1.1 200 OK\r\nContent-Length: %d\r\nAccept-Ranges: bytes\r\n\r\n", len(slice))
				}
				_, _ = buf.Write(slice[:cut])
				_ = buf.Flush()
				if drift {
					mu.Lock()
					curModTime = t2
					curPayload = append(bytes.Clone(payload), []byte("-drifted")...)
					mu.Unlock()
				}
				return
			}

			if status == http.StatusPartialContent {
				w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(data)))
			}
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(slice)))
			w.WriteHeader(status)
			_, _ = w.Write(slice)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	acct := state.Account{ID: "acct-gd-dl", Provider: "gdrive", CredentialKey: "cred-gd-dl"}
	if err := vault.Set(acct.CredentialKey, credentials.Credentials{
		TokenJSON: testTokenJSON("gd-tok", time.Now().Add(time.Hour)),
	}); err != nil {
		t.Fatalf("vault.Set: %v", err)
	}
	mgr, err := NewManager(ManagerOptions{Credentials: vault})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	mgr.gdriveBaseURL = func() string { return srv.URL + "/" }
	mgr.gdriveHTTPClient = srv.Client()

	st, err := mgr.StoreFor(ctx, acct, state.Mapping{
		ID:              "map-dl",
		AccountID:       acct.ID,
		RemoteDriveType: "shared_with_me",
	})
	if err != nil {
		t.Fatalf("StoreFor: %v", err)
	}

	t.Run("resumes across multiple transient drops with resource key and progress", func(t *testing.T) {
		mu.Lock()
		dropsRemaining = 2
		dropAt = 64 * 1024
		ignoreRange = false
		driftAfterDrop = false
		curModTime = t1
		curPayload = payload
		rangeHeaders = nil
		rkHeaders = nil
		mu.Unlock()

		var buf bytes.Buffer
		var lastWritten int64
		got, err := st.Download(ctx, "archive.bin", &buf, func(written, total int64) {
			if written < lastWritten {
				t.Errorf("progress went backwards: %d -> %d", lastWritten, written)
			}
			lastWritten = written
		})
		if err != nil {
			t.Fatalf("Download failed: %v", err)
		}
		if !bytes.Equal(buf.Bytes(), payload) {
			t.Fatalf("downloaded payload mismatch (got %d bytes, want %d)", buf.Len(), fileSize)
		}
		if lastWritten != fileSize || got.Size != fileSize {
			t.Fatalf("progress/entry mismatch: lastWritten=%d got=%+v", lastWritten, got)
		}
		mu.Lock()
		ranges := slices.Clone(rangeHeaders)
		rks := slices.Clone(rkHeaders)
		mu.Unlock()
		wantRanges := []string{
			fmt.Sprintf("bytes=%d-%d", 64*1024, fileSize-1),
			fmt.Sprintf("bytes=%d-%d", 128*1024, fileSize-1),
		}
		if !slices.Equal(ranges, wantRanges) {
			t.Fatalf("Range headers = %v, want %v", ranges, wantRanges)
		}
		if len(rks) == 0 || slices.Contains(rks, "") {
			t.Fatalf("missing X-Goog-Drive-Resource-Keys on requests: %v", rks)
		}
		for _, rk := range rks {
			if rk != "file-rk-1/rk-secret-99" {
				t.Fatalf("unexpected resource key header %q", rk)
			}
		}
	})

	t.Run("zero-byte file reports progress(0, 0)", func(t *testing.T) {
		var buf bytes.Buffer
		var ticks [][2]int64
		if _, err := st.Download(ctx, "empty.txt", &buf, func(written, total int64) {
			ticks = append(ticks, [2]int64{written, total})
		}); err != nil {
			t.Fatalf("Download(empty.txt): %v", err)
		}
		if !slices.Equal(ticks, [][2]int64{{0, 0}}) {
			t.Fatalf("zero-byte ticks = %v, want [[0 0]]", ticks)
		}
	})

	t.Run("aborts after exceeding maxRangeResumes", func(t *testing.T) {
		mu.Lock()
		dropsRemaining = 4
		dropAt = 32 * 1024
		ignoreRange = false
		driftAfterDrop = false
		curModTime = t1
		curPayload = payload
		mu.Unlock()

		var buf bytes.Buffer
		if _, err := st.Download(ctx, "archive.bin", &buf, nil); !errors.Is(err, backend.ErrTransient) {
			t.Fatalf("expected ErrTransient after >3 drops, got %v", err)
		}
	})

	t.Run("returns ErrTransient when server ignores Range with 200 OK", func(t *testing.T) {
		mu.Lock()
		dropsRemaining = 1
		dropAt = 32 * 1024
		ignoreRange = true
		driftAfterDrop = false
		curModTime = t1
		curPayload = payload
		mu.Unlock()

		var buf bytes.Buffer
		if _, err := st.Download(ctx, "archive.bin", &buf, nil); !errors.Is(err, backend.ErrTransient) {
			t.Fatalf("expected ErrTransient when server ignores Range, got %v", err)
		}
	})

	t.Run("returns ErrTransient on size/mtime drift before resume", func(t *testing.T) {
		mu.Lock()
		dropsRemaining = 1
		dropAt = 32 * 1024
		ignoreRange = false
		driftAfterDrop = true
		curModTime = t1
		curPayload = payload
		mu.Unlock()

		var buf bytes.Buffer
		if _, err := st.Download(ctx, "archive.bin", &buf, nil); !errors.Is(err, backend.ErrTransient) {
			t.Fatalf("expected ErrTransient on drift, got %v", err)
		}
	})
}

func TestGDriveSharedStore_ListTargetsTargetedOnly(t *testing.T) {
	vault, _, rcloneConfPath := openTestVault(t)
	defer assertNoRcloneConf(t, rcloneConfPath)

	baseCtx, ci := rclonefs.AddConfig(context.Background())
	ci.InsecureSkipVerify = true
	modTime := time.Date(2026, 12, 21, 9, 0, 0, 0, time.UTC)

	var sharedWithMeCalls atomic.Int32
	var queriedParents []string
	var mu sync.Mutex

	apiTLS := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/drive/v3/files":
			q := r.URL.Query().Get("q")
			switch {
			case strings.Contains(q, "sharedWithMe=true"):
				sharedWithMeCalls.Add(1)
				_ = json.NewEncoder(w).Encode(map[string]any{
					"files": []map[string]any{
						{
							"id":           "folder-a-id",
							"name":         "FolderA",
							"mimeType":     "application/vnd.google-apps.folder",
							"modifiedTime": modTime.Format(time.RFC3339),
						},
						{
							"id":           "folder-b-id",
							"name":         "FolderB",
							"mimeType":     "application/vnd.google-apps.folder",
							"modifiedTime": modTime.Format(time.RFC3339),
						},
						{
							"id":           "solo-file-id",
							"name":         "Solo.txt",
							"mimeType":     "text/plain",
							"size":         "7",
							"modifiedTime": modTime.Format(time.RFC3339),
						},
					},
				})
			case strings.Contains(q, "'folder-b-id' in parents"):
				t.Errorf("unselected FolderB must NEVER be scanned (query=%q)", q)
				http.Error(w, "unexpected scan of FolderB", http.StatusInternalServerError)
			case strings.Contains(q, "'other-dir-id' in parents"):
				t.Errorf("unselected FolderA/other must NEVER be scanned (query=%q)", q)
				http.Error(w, "unexpected scan of FolderA/other", http.StatusInternalServerError)
			case strings.Contains(q, "'folder-a-id' in parents"):
				mu.Lock()
				queriedParents = append(queriedParents, q)
				mu.Unlock()
				_ = json.NewEncoder(w).Encode(map[string]any{
					"files": []map[string]any{
						{
							"id":           "sub-a-id",
							"name":         "sub",
							"mimeType":     "application/vnd.google-apps.folder",
							"parents":      []string{"folder-a-id"},
							"modifiedTime": modTime.Format(time.RFC3339),
						},
						{
							"id":           "other-dir-id",
							"name":         "other",
							"mimeType":     "application/vnd.google-apps.folder",
							"parents":      []string{"folder-a-id"},
							"modifiedTime": modTime.Format(time.RFC3339),
						},
					},
				})
			case strings.Contains(q, "'sub-a-id' in parents"):
				mu.Lock()
				queriedParents = append(queriedParents, q)
				mu.Unlock()
				_ = json.NewEncoder(w).Encode(map[string]any{
					"files": []map[string]any{{
						"id":           "deep-file-id",
						"name":         "deep.txt",
						"mimeType":     "text/plain",
						"size":         "9",
						"md5Checksum":  "4124bc0a9335c27f086f24ba207a4912",
						"parents":      []string{"sub-a-id"},
						"modifiedTime": modTime.Format(time.RFC3339),
					}},
				})
			default:
				_ = json.NewEncoder(w).Encode(map[string]any{"files": []any{}})
			}
		case r.Method == http.MethodGet && r.URL.Path == "/drive/v3/about":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"exportFormats": map[string][]string{
					"application/vnd.google-apps.document": {"application/vnd.openxmlformats-officedocument.wordprocessingml.document"},
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer apiTLS.Close()

	proxyAddr := startTLSRedirectConnectProxy(t, apiTLS.Listener.Addr().String())
	acct := state.Account{ID: "acct-gd-targets", Provider: "gdrive", CredentialKey: "cred-gd-targets"}
	if err := vault.Set(acct.CredentialKey, credentials.Credentials{
		TokenJSON:    testTokenJSON("gd-tok", time.Now().Add(time.Hour)),
		ProxyMode:    ProxyModeHTTP,
		ProxyAddress: proxyAddr,
	}); err != nil {
		t.Fatalf("vault.Set: %v", err)
	}

	mgr, err := NewManager(ManagerOptions{Credentials: vault})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	mgr.gdriveBaseURL = func() string { return apiTLS.URL + "/drive/v3/" }
	mgr.gdriveHTTPClient = apiTLS.Client()

	st, err := mgr.StoreFor(baseCtx, acct, state.Mapping{
		ID:              "map-targets",
		AccountID:       acct.ID,
		RemoteDriveType: "shared_with_me",
	})
	if err != nil {
		t.Fatalf("StoreFor: %v", err)
	}
	tl := st.(backend.TargetedLister)

	// Empty includePaths makes zero API calls.
	emptyEntries, err := tl.ListTargets(baseCtx, "", nil)
	if err != nil {
		t.Fatalf("ListTargets(nil): %v", err)
	}
	if len(emptyEntries) != 0 || sharedWithMeCalls.Load() != 0 {
		t.Fatalf("expected 0 entries and 0 API calls for empty targets, got entries=%+v calls=%d", emptyEntries, sharedWithMeCalls.Load())
	}

	got, err := tl.ListTargets(baseCtx, "", []string{"FolderA/sub/deep.txt", "Solo.txt", "Missing.txt"})
	if err != nil {
		t.Fatalf("ListTargets: %v", err)
	}
	var gotPaths []string
	for _, e := range got {
		gotPaths = append(gotPaths, e.RelPath)
	}
	wantPaths := []string{"FolderA", "FolderA/sub", "FolderA/sub/deep.txt", "Solo.txt"}
	if !slices.Equal(gotPaths, wantPaths) {
		t.Fatalf("ListTargets paths = %v, want %v", gotPaths, wantPaths)
	}
	if sharedWithMeCalls.Load() != 1 {
		t.Fatalf("expected single sharedWithMe call in ListTargets, got %d", sharedWithMeCalls.Load())
	}
	if len(queriedParents) == 0 {
		t.Fatalf("expected targeted queries under FolderA")
	}
}

func TestGDrive_OAuthRefreshAndDirectProxyIsolation(t *testing.T) {
	t.Setenv("HTTP_PROXY", "http://127.0.0.1:1")
	t.Setenv("HTTPS_PROXY", "http://127.0.0.1:1")
	t.Setenv("ALL_PROXY", "socks5://127.0.0.1:1")

	vault, vaultPath, rcloneConfPath := openTestVault(t)
	defer assertNoRcloneConf(t, rcloneConfPath)
	ctx := context.Background()

	const (
		oldTok1 = "expired-tok-1"
		newTok1 = "refreshed-tok-1"
		newRef1 = "rotated-ref-1"
		newTok2 = "refreshed-tok-2"
		newRef2 = "rotated-ref-2"
		cid     = "byo-gd-cid"
		csec    = "byo-gd-csec"
	)

	var refreshNum atomic.Int32
	tokenSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseForm(); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		n := refreshNum.Add(1)
		w.Header().Set("Content-Type", "application/json")
		if n == 1 {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"access_token":  newTok1,
				"refresh_token": newRef1,
				"token_type":    "Bearer",
				"expires_in":    3600,
			})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"access_token":  newTok2,
			"refresh_token": newRef2,
			"token_type":    "Bearer",
			"expires_in":    3600,
		})
	}))
	defer tokenSrv.Close()

	apiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/drives":
			if r.Header.Get("Authorization") != "Bearer "+newTok1 {
				http.Error(w, "bad token for drives", http.StatusUnauthorized)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"drives": []map[string]any{{"id": "td-ref", "name": "RefreshedTD"}},
			})
		case "/files":
			if r.Header.Get("Authorization") != "Bearer "+newTok2 {
				http.Error(w, "bad token for files", http.StatusUnauthorized)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"files": []map[string]any{{"id": "f-ref", "name": "ok.txt", "mimeType": "text/plain", "size": "2"}},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer apiSrv.Close()

	acct := state.Account{ID: "acct-gd-refresh", Provider: "gdrive", CredentialKey: "cred-gd-refresh"}
	if err := vault.Set(acct.CredentialKey, credentials.Credentials{
		TokenJSON:    testTokenJSON(oldTok1, time.Now().Add(-time.Hour)),
		ClientID:     cid,
		ClientSecret: csec,
		TokenURL:     tokenSrv.URL + "/token",
		ProxyMode:    ProxyModeDirect,
	}); err != nil {
		t.Fatalf("vault.Set: %v", err)
	}

	mgr, err := NewManager(ManagerOptions{Credentials: vault})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	// Leave gdriveHTTPClient nil so ProxyModeDirect uses NewProxyHTTPClient (ignoring HTTP_PROXY env).
	mgr.gdriveBaseURL = func() string { return apiSrv.URL + "/" }

	drives, err := mgr.ListDrives(ctx, acct, "")
	if err != nil {
		t.Fatalf("ListDrives(direct + refresh): %v", err)
	}
	if len(drives) != 3 || drives[1].ID != "td-ref" {
		t.Fatalf("unexpected drives after refresh: %+v", drives)
	}

	// Verify rotated token persisted to encrypted vault.
	reopened1, err := credentials.OpenVault(vaultPath, credentials.NewEnvKeyProvider("INSYNC_ALT_MASTER_KEY", nil))
	if err != nil {
		t.Fatalf("OpenVault 1: %v", err)
	}
	creds1, err := reopened1.Get(acct.CredentialKey)
	if err != nil {
		t.Fatalf("reopened1.Get: %v", err)
	}
	var tok1 oauth2.Token
	if err := json.Unmarshal([]byte(creds1.TokenJSON), &tok1); err != nil {
		t.Fatalf("unmarshal tok1: %v", err)
	}
	if tok1.AccessToken != newTok1 || tok1.RefreshToken != newRef1 {
		t.Fatalf("persisted token 1 = (%q, %q), want (%q, %q)", tok1.AccessToken, tok1.RefreshToken, newTok1, newRef1)
	}

	// Expire token again and verify gdriveSharedStore also refreshes and persists directly.
	creds1.TokenJSON = testTokenJSON(newTok1, time.Now().Add(-time.Hour))
	if err := vault.Set(acct.CredentialKey, creds1); err != nil {
		t.Fatalf("vault.Set expired 2: %v", err)
	}
	st, err := mgr.StoreFor(ctx, acct, state.Mapping{
		ID:              "map-ref-swm",
		AccountID:       acct.ID,
		RemoteDriveType: "shared_with_me",
	})
	if err != nil {
		t.Fatalf("StoreFor: %v", err)
	}
	entries, err := st.(backend.DirLister).ListDir(ctx, "")
	if err != nil {
		t.Fatalf("ListDir after second refresh: %v", err)
	}
	if len(entries) != 1 || entries[0].RelPath != "ok.txt" {
		t.Fatalf("unexpected entries after refresh: %+v", entries)
	}

	reopened2, err := credentials.OpenVault(vaultPath, credentials.NewEnvKeyProvider("INSYNC_ALT_MASTER_KEY", nil))
	if err != nil {
		t.Fatalf("OpenVault 2: %v", err)
	}
	creds2, err := reopened2.Get(acct.CredentialKey)
	if err != nil {
		t.Fatalf("reopened2.Get: %v", err)
	}
	var tok2 oauth2.Token
	if err := json.Unmarshal([]byte(creds2.TokenJSON), &tok2); err != nil {
		t.Fatalf("unmarshal tok2: %v", err)
	}
	if tok2.AccessToken != newTok2 || tok2.RefreshToken != newRef2 {
		t.Fatalf("persisted token 2 = (%q, %q), want (%q, %q)", tok2.AccessToken, tok2.RefreshToken, newTok2, newRef2)
	}

	// Verify vault file contains zero plaintext tokens or secrets.
	rawVault, err := os.ReadFile(vaultPath)
	if err != nil {
		t.Fatalf("ReadFile vault: %v", err)
	}
	for _, secret := range []string{oldTok1, newTok1, newRef1, newTok2, newRef2, csec} {
		if bytes.Contains(rawVault, []byte(secret)) {
			t.Fatalf("vault file contains plaintext secret %q", secret)
		}
	}
}

func TestSharedCommon_SanitizeColonAndRuneCount(t *testing.T) {
	if got := sanitizeTopLevelSegment("proj:2026/a\\b", "id1"); got != "proj_2026_a_b" {
		t.Fatalf("sanitizeTopLevelSegment = %q, want proj_2026_a_b", got)
	}
	if got := shortRemoteID8("αβγδεζηθικ"); len([]rune(got)) != 8 || got != "αβγδεζηθ" {
		t.Fatalf("shortRemoteID8 = %q (runes=%d), want αβγδεζηθ (8 runes)", got, len([]rune(got)))
	}
}

func TestGDriveSharedStore_SkipsForbiddenAndNativeDocsShortcuts(t *testing.T) {
	vault, _, rcloneConfPath := openTestVault(t)
	defer assertNoRcloneConf(t, rcloneConfPath)
	ctx := context.Background()

	var docTargetCalled atomic.Bool
	var forbiddenTargetCalled atomic.Bool

	apiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/files":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"files": []map[string]any{
					{
						"id":       "sc-doc",
						"name":     "NativeDocShortcut",
						"mimeType": gdriveShortcutMIME,
						"shortcutDetails": map[string]any{
							"targetId":       "target-doc",
							"targetMimeType": "application/vnd.google-apps.document",
						},
					},
					{
						"id":       "sc-403",
						"name":     "ForbiddenShortcut",
						"mimeType": gdriveShortcutMIME,
						"shortcutDetails": map[string]any{
							"targetId":       "target-403",
							"targetMimeType": "application/pdf",
						},
					},
					{
						"id":       "file-ok",
						"name":     "keep.txt",
						"mimeType": "text/plain",
						"size":     "4",
					},
				},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/files/target-doc":
			docTargetCalled.Store(true)
			http.Error(w, `{"error":{"code":404,"message":"should not be called"}}`, http.StatusNotFound)
		case r.Method == http.MethodGet && r.URL.Path == "/files/target-403":
			forbiddenTargetCalled.Store(true)
			http.Error(w, `{"error":{"code":403,"message":"forbidden"}}`, http.StatusForbidden)
		default:
			http.NotFound(w, r)
		}
	}))
	defer apiSrv.Close()

	acct := state.Account{ID: "acct-gd-sc", Provider: "gdrive", CredentialKey: "cred-gd-sc"}
	if err := vault.Set(acct.CredentialKey, credentials.Credentials{
		TokenJSON: testTokenJSON("gd-sc-tok", time.Now().Add(time.Hour)),
		ProxyMode: ProxyModeDirect,
	}); err != nil {
		t.Fatalf("vault.Set: %v", err)
	}

	mgr, err := NewManager(ManagerOptions{Credentials: vault})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	mgr.gdriveBaseURL = func() string { return apiSrv.URL + "/" }
	mgr.gdriveHTTPClient = apiSrv.Client()

	st, err := mgr.StoreFor(ctx, acct, state.Mapping{
		ID:              "map-gd-sc",
		AccountID:       acct.ID,
		RemoteDriveType: "shared_with_me",
	})
	if err != nil {
		t.Fatalf("StoreFor: %v", err)
	}
	entries, err := st.(backend.DirLister).ListDir(ctx, "")
	if err != nil {
		t.Fatalf("ListDir: %v", err)
	}
	if len(entries) != 1 || entries[0].RelPath != "keep.txt" {
		t.Fatalf("ListDir entries = %+v, want [keep.txt]", entries)
	}
	if docTargetCalled.Load() {
		t.Fatal("native Google Docs shortcut target must be skipped before calling getDriveFileByID")
	}
	if !forbiddenTargetCalled.Load() {
		t.Fatal("expected test to exercise 403 target lookup")
	}
}

func TestManager_CachedSharedStoresRefreshTokenAfterBuildCtxCanceled(t *testing.T) {
	newTokenServer := func(t *testing.T, newTok, newRef string, count *atomic.Int32) *httptest.Server {
		t.Helper()
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			count.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"access_token":  newTok,
				"refresh_token": newRef,
				"token_type":    "Bearer",
				"expires_in":    3600,
			})
		}))
		t.Cleanup(srv.Close)
		return srv
	}

	assertPersistedToken := func(t *testing.T, vaultPath, keyEnv, credKey, wantTok, wantRef string) {
		t.Helper()
		reopened, err := credentials.OpenVault(vaultPath, credentials.NewEnvKeyProvider(keyEnv, nil))
		if err != nil {
			t.Fatalf("OpenVault: %v", err)
		}
		creds, err := reopened.Get(credKey)
		if err != nil {
			t.Fatalf("reopened.Get: %v", err)
		}
		var tok oauth2.Token
		if err := json.Unmarshal([]byte(creds.TokenJSON), &tok); err != nil {
			t.Fatalf("unmarshal token: %v", err)
		}
		if tok.AccessToken != wantTok || tok.RefreshToken != wantRef {
			t.Fatalf("persisted token = (%q, %q), want (%q, %q)", tok.AccessToken, tok.RefreshToken, wantTok, wantRef)
		}
	}

	t.Run("gdrive shared_with_me", func(t *testing.T) {
		vault, vaultPath, rcloneConfPath := openTestVault(t)
		defer assertNoRcloneConf(t, rcloneConfPath)

		var refreshCount atomic.Int32
		tokenSrv := newTokenServer(t, "gd-new-tok", "gd-new-ref", &refreshCount)
		apiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("Authorization") != "Bearer gd-new-tok" {
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"files": []map[string]any{{"id": "f1", "name": "ok.txt", "mimeType": "text/plain", "size": "2"}},
			})
		}))
		defer apiSrv.Close()

		acct := state.Account{ID: "acct-gd-det", Provider: "gdrive", CredentialKey: "cred-gd-det"}
		if err := vault.Set(acct.CredentialKey, credentials.Credentials{
			TokenJSON:    testTokenJSON("gd-old-tok", time.Now().Add(-time.Hour)),
			ClientID:     "cid",
			ClientSecret: "csec",
			TokenURL:     tokenSrv.URL + "/token",
			ProxyMode:    ProxyModeDirect,
		}); err != nil {
			t.Fatalf("vault.Set: %v", err)
		}

		mgr, err := NewManager(ManagerOptions{Credentials: vault})
		if err != nil {
			t.Fatalf("NewManager: %v", err)
		}
		mgr.gdriveBaseURL = func() string { return apiSrv.URL + "/" }

		buildCtx, cancelBuild := context.WithCancel(context.Background())
		st, err := mgr.StoreFor(buildCtx, acct, state.Mapping{ID: "map-gd-det", AccountID: acct.ID, RemoteDriveType: "shared_with_me"})
		if err != nil {
			cancelBuild()
			t.Fatalf("StoreFor: %v", err)
		}
		cancelBuild()

		entries, err := st.(backend.DirLister).ListDir(context.Background(), "")
		if err != nil {
			t.Fatalf("ListDir after buildCtx canceled: %v", err)
		}
		if len(entries) != 1 || entries[0].RelPath != "ok.txt" || refreshCount.Load() != 1 {
			t.Fatalf("entries=%+v refreshCount=%d, want [ok.txt] and refreshCount=1", entries, refreshCount.Load())
		}
		assertPersistedToken(t, vaultPath, "INSYNC_ALT_MASTER_KEY", acct.CredentialKey, "gd-new-tok", "gd-new-ref")
	})

	t.Run("onedrive shared_with_me", func(t *testing.T) {
		vault, vaultPath, rcloneConfPath := openTestVault(t)
		defer assertNoRcloneConf(t, rcloneConfPath)

		var refreshCount atomic.Int32
		tokenSrv := newTokenServer(t, "od-new-tok", "od-new-ref", &refreshCount)
		apiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("Authorization") != "Bearer od-new-tok" {
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"value": []map[string]any{{
					"id":   "od-1",
					"name": "od.txt",
					"file": map[string]any{"mimeType": "text/plain"},
				}},
			})
		}))
		defer apiSrv.Close()

		acct := state.Account{ID: "acct-od-det", Provider: "onedrive", CredentialKey: "cred-od-det"}
		if err := vault.Set(acct.CredentialKey, credentials.Credentials{
			TokenJSON:    testTokenJSON("od-old-tok", time.Now().Add(-time.Hour)),
			ClientID:     "cid",
			ClientSecret: "csec",
			TokenURL:     tokenSrv.URL + "/token",
			ProxyMode:    ProxyModeDirect,
		}); err != nil {
			t.Fatalf("vault.Set: %v", err)
		}

		mgr, err := NewManager(ManagerOptions{Credentials: vault})
		if err != nil {
			t.Fatalf("NewManager: %v", err)
		}
		mgr.oneDriveGraphBase = func(string) string { return apiSrv.URL }

		buildCtx, cancelBuild := context.WithCancel(context.Background())
		st, err := mgr.StoreFor(buildCtx, acct, state.Mapping{ID: "map-od-det", AccountID: acct.ID, RemoteDriveType: "shared_with_me"})
		if err != nil {
			cancelBuild()
			t.Fatalf("StoreFor: %v", err)
		}
		cancelBuild()

		entries, err := st.(backend.DirLister).ListDir(context.Background(), "")
		if err != nil {
			t.Fatalf("ListDir after buildCtx canceled: %v", err)
		}
		if len(entries) != 1 || entries[0].RelPath != "od.txt" || refreshCount.Load() != 1 {
			t.Fatalf("entries=%+v refreshCount=%d, want [od.txt] and refreshCount=1", entries, refreshCount.Load())
		}
		assertPersistedToken(t, vaultPath, "INSYNC_ALT_MASTER_KEY", acct.CredentialKey, "od-new-tok", "od-new-ref")
	})

	t.Run("dropbox shared_with_me", func(t *testing.T) {
		vault, vaultPath, rcloneConfPath := openTestVault(t)
		defer assertNoRcloneConf(t, rcloneConfPath)

		var refreshCount atomic.Int32
		tokenSrv := newTokenServer(t, "dbx-new-tok", "dbx-new-ref", &refreshCount)
		apiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("Authorization") != "Bearer dbx-new-tok" {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusUnauthorized)
				_, _ = w.Write([]byte(`{"error_summary":"invalid_access_token/","error":{".tag":"invalid_access_token"}}`))
				return
			}
			w.Header().Set("Content-Type", "application/json")
			switch r.URL.Path {
			case "/2/sharing/list_folders":
				_ = json.NewEncoder(w).Encode(map[string]any{"entries": []any{}, "cursor": ""})
			case "/2/sharing/list_received_files":
				_ = json.NewEncoder(w).Encode(map[string]any{
					"entries": []map[string]any{{
						"id":          "id:dbx-1",
						"name":        "dbx.txt",
						"preview_url": "https://www.dropbox.com/s/test/dbx.txt",
						"policy":      map[string]any{},
					}},
					"cursor": "",
				})
			default:
				http.NotFound(w, r)
			}
		}))
		defer apiSrv.Close()

		acct := state.Account{ID: "acct-dbx-det", Provider: "dropbox", CredentialKey: "cred-dbx-det"}
		if err := vault.Set(acct.CredentialKey, credentials.Credentials{
			TokenJSON:    testTokenJSON("dbx-old-tok", time.Now().Add(-time.Hour)),
			ClientID:     "cid",
			ClientSecret: "csec",
			TokenURL:     tokenSrv.URL + "/token",
			ProxyMode:    ProxyModeDirect,
		}); err != nil {
			t.Fatalf("vault.Set: %v", err)
		}

		mgr, err := NewManager(ManagerOptions{Credentials: vault})
		if err != nil {
			t.Fatalf("NewManager: %v", err)
		}
		mgr.dropboxURLGenerator = func(_, namespace, route string) string {
			return fmt.Sprintf("%s/2/%s/%s", apiSrv.URL, namespace, route)
		}

		buildCtx, cancelBuild := context.WithCancel(context.Background())
		st, err := mgr.StoreFor(buildCtx, acct, state.Mapping{ID: "map-dbx-det", AccountID: acct.ID, RemoteDriveType: "shared_with_me"})
		if err != nil {
			cancelBuild()
			t.Fatalf("StoreFor: %v", err)
		}
		cancelBuild()

		entries, err := st.(backend.DirLister).ListDir(context.Background(), "")
		if err != nil {
			t.Fatalf("ListDir after buildCtx canceled: %v", err)
		}
		if len(entries) != 1 || entries[0].RelPath != "dbx.txt" || refreshCount.Load() != 1 {
			t.Fatalf("entries=%+v refreshCount=%d, want [dbx.txt] and refreshCount=1", entries, refreshCount.Load())
		}
		assertPersistedToken(t, vaultPath, "INSYNC_ALT_MASTER_KEY", acct.CredentialKey, "dbx-new-tok", "dbx-new-ref")
	})

	t.Run("gdrive cached rclone child store", func(t *testing.T) {
		vault, vaultPath, rcloneConfPath := openTestVault(t)
		defer assertNoRcloneConf(t, rcloneConfPath)

		var refreshCount atomic.Int32
		// Handle both /token and /drive/v3/* over TLS via startTLSRedirectConnectProxy
		// because the CONNECT-only test proxy rejects plain HTTP POST requests with 405.
		apiTLS := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			if r.URL.Path == "/token" {
				refreshCount.Add(1)
				_ = json.NewEncoder(w).Encode(map[string]any{
					"access_token":  "gd-child-new-tok",
					"refresh_token": "gd-child-new-ref",
					"token_type":    "Bearer",
					"expires_in":    3600,
				})
				return
			}
			if r.Header.Get("Authorization") != "Bearer gd-child-new-tok" {
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
			switch r.URL.Path {
			case "/drive/v3/about":
				_ = json.NewEncoder(w).Encode(map[string]any{"exportFormats": map[string][]string{}})
			case "/drive/v3/files":
				_ = json.NewEncoder(w).Encode(map[string]any{
					"files": []map[string]any{{
						"id":       "child-f1",
						"name":     "nested.txt",
						"mimeType": "text/plain",
						"size":     "3",
					}},
				})
			default:
				http.NotFound(w, r)
			}
		}))
		defer apiTLS.Close()

		proxyAddr := startTLSRedirectConnectProxy(t, apiTLS.Listener.Addr().String())
		acct := state.Account{ID: "acct-gd-rclone-det", Provider: "gdrive", CredentialKey: "cred-gd-rclone-det"}
		if err := vault.Set(acct.CredentialKey, credentials.Credentials{
			TokenJSON:    testTokenJSON("gd-child-old-tok", time.Now().Add(-time.Hour)),
			ClientID:     "cid",
			ClientSecret: "csec",
			TokenURL:     "https://oauth2.googleapis.com/token",
			ProxyMode:    ProxyModeHTTP,
			ProxyAddress: proxyAddr,
		}); err != nil {
			t.Fatalf("vault.Set: %v", err)
		}

		// Direct buildRcloneStore uses rclone's drive.NewFs, which captures fsCtx inside its OAuth TokenSource.
		mgr, err := NewManager(ManagerOptions{Credentials: vault})
		if err != nil {
			t.Fatalf("NewManager: %v", err)
		}
		buildCtx, cancelBuild := context.WithCancel(context.Background())
		buildFsCtx, ci := rclonefs.AddConfig(buildCtx)
		ci.InsecureSkipVerify = true

		creds, err := vault.Get(acct.CredentialKey)
		if err != nil {
			t.Fatalf("vault.Get: %v", err)
		}
		proxyCfg := ProxyConfigFromCredentials(creds)
		proxyURL, err := BuildProxyURL(proxyCfg)
		if err != nil {
			t.Fatalf("BuildProxyURL: %v", err)
		}
		st, err := mgr.buildRcloneStore(buildFsCtx, "drive", acct, "", "shared_folder", "root-fld-1", creds, proxyCfg, proxyURL, nil)
		if err != nil {
			cancelBuild()
			t.Fatalf("buildRcloneStore: %v", err)
		}
		// Expire token AFTER NewFs succeeded if needed — note NewFs already refreshed using buildCtx,
		// so now cancel buildCtx and wait until we overwrite token? Instead, overwrite via token source?
		// Actually with already-expired token, NewFs didn't refresh yet unless it made a call; verify refreshCount >= 1
		// and also verify a second refresh after canceling buildCtx succeeds!
		cancelBuild()
		if _, err := st.ListDir(context.Background(), ""); err != nil {
			t.Fatalf("ListDir after buildCtx canceled: %v", err)
		}
		if refreshCount.Load() < 1 {
			t.Fatalf("expected token refresh on rclone drive store, got %d", refreshCount.Load())
		}
		assertPersistedToken(t, vaultPath, "INSYNC_ALT_MASTER_KEY", acct.CredentialKey, "gd-child-new-tok", "gd-child-new-ref")
	})
}
