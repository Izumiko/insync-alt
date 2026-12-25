package rcloneadapter

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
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

func TestOneDriveSearchSitesAndListDrives(t *testing.T) {
	vault, _, rcloneConfPath := openTestVault(t)
	defer assertNoRcloneConf(t, rcloneConfPath)
	ctx := context.Background()

	var (
		mu               sync.Mutex
		siteSearchQuery  string
		followedSiteReqs []string
		denySharePoint   atomic.Bool
		force401         atomic.Bool
		force429         atomic.Bool
	)

	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if force401.Load() {
			http.Error(w, `{"error":{"code":"InvalidAuthenticationToken","message":"expired"}}`, http.StatusUnauthorized)
			return
		}
		if force429.Load() {
			w.Header().Set("Retry-After", "7")
			http.Error(w, `{"error":{"code":"activityLimitReached","message":"slow down"}}`, http.StatusTooManyRequests)
			return
		}
		if r.Header.Get("Authorization") != "Bearer od-tok" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1.0/sites":
			mu.Lock()
			siteSearchQuery = r.URL.RawQuery
			mu.Unlock()
			switch r.URL.Query().Get("$skiptoken") {
			case "":
				_ = json.NewEncoder(w).Encode(map[string]any{
					"@odata.nextLink": srv.URL + "/v1.0/sites?search=eng+team&$skiptoken=p2",
					"value": []map[string]any{{
						"id":          "contoso.sharepoint.com,site-1,web-1",
						"displayName": "Engineering Hub",
						"webUrl":      "https://contoso.sharepoint.com/sites/eng",
					}},
				})
			case "p2":
				_ = json.NewEncoder(w).Encode(map[string]any{
					"value": []map[string]any{{
						"id":     "contoso.sharepoint.com,site-2,web-2",
						"name":   "Eng Ops",
						"webUrl": "https://contoso.sharepoint.com/sites/eng-ops",
					}},
				})
			default:
				http.Error(w, "bad skiptoken", http.StatusBadRequest)
			}

		case r.Method == http.MethodGet && r.URL.Path == "/v1.0/me/drive":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":        "drv-me-1",
				"name":      "OneDrive",
				"driveType": "business",
				"webUrl":    "https://contoso-my.sharepoint.com/personal/alice",
				"owner": map[string]any{
					"user": map[string]any{"displayName": "Alice"},
				},
			})

		case r.Method == http.MethodGet && r.URL.Path == "/v1.0/me/drives":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"value": []map[string]any{
					{
						"id":        "drv-me-1",
						"name":      "OneDrive",
						"driveType": "business",
						"webUrl":    "https://contoso-my.sharepoint.com/personal/alice",
						"owner": map[string]any{
							"user": map[string]any{"displayName": "Alice"},
						},
					},
					{
						"id":        "drv-secondary-2",
						"name":      "Archive Vault",
						"driveType": "business",
					},
				},
			})

		case r.Method == http.MethodGet && r.URL.Path == "/v1.0/sites/root/drives":
			if denySharePoint.Load() {
				http.Error(w, `{"error":{"code":"accessDenied","message":"no sites permission"}}`, http.StatusForbidden)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"value": []map[string]any{{
					"id":        "drv-sp-root-1",
					"name":      "Documents",
					"driveType": "documentLibrary",
					"webUrl":    "https://contoso.sharepoint.com/Shared%20Documents",
				}},
			})

		case r.Method == http.MethodGet && r.URL.Path == "/v1.0/me/followedSites":
			if denySharePoint.Load() {
				http.Error(w, `{"error":{"code":"itemNotFound","message":"unsupported"}}`, http.StatusNotFound)
				return
			}
			switch r.URL.Query().Get("$skiptoken") {
			case "":
				var page1 []map[string]any
				for i := 1; i <= 15; i++ {
					page1 = append(page1, map[string]any{
						"id":          fmt.Sprintf("site-f-%02d", i),
						"displayName": fmt.Sprintf("Followed %02d", i),
					})
				}
				_ = json.NewEncoder(w).Encode(map[string]any{
					"@odata.nextLink": srv.URL + "/v1.0/me/followedSites?$skiptoken=p2",
					"value":           page1,
				})
			case "p2":
				var page2 []map[string]any
				for i := 16; i <= 22; i++ {
					page2 = append(page2, map[string]any{
						"id":          fmt.Sprintf("site-f-%02d", i),
						"displayName": fmt.Sprintf("Followed %02d", i),
					})
				}
				_ = json.NewEncoder(w).Encode(map[string]any{
					"value": page2,
				})
			}

		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/v1.0/sites/") && strings.HasSuffix(r.URL.Path, "/drives"):
			siteID := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/v1.0/sites/"), "/drives")
			if strings.HasPrefix(siteID, "site-f-") {
				mu.Lock()
				followedSiteReqs = append(followedSiteReqs, siteID)
				mu.Unlock()
				switch siteID {
				case "site-f-01":
					_ = json.NewEncoder(w).Encode(map[string]any{
						"value": []map[string]any{
							{
								"id":        "drv-sp-root-1", // duplicate of /sites/root/drives should be deduped
								"name":      "Documents",
								"driveType": "documentLibrary",
							},
							{
								"id":        "drv-followed-1",
								"name":      "Team Wiki",
								"driveType": "documentLibrary",
							},
						},
					})
				case "site-f-02":
					// Individual site 403 must not fail the overall ListDrives call.
					http.Error(w, `{"error":{"code":"accessDenied","message":"site denied"}}`, http.StatusForbidden)
				default:
					_ = json.NewEncoder(w).Encode(map[string]any{"value": []any{}})
				}
				return
			}
			if siteID == "contoso.sharepoint.com,site-1,web-1" {
				_ = json.NewEncoder(w).Encode(map[string]any{
					"value": []map[string]any{{
						"id":     "drv-site-lib-1",
						"name":   "Specs",
						"webUrl": "https://contoso.sharepoint.com/sites/eng/Specs",
						"owner": map[string]any{
							"user": map[string]any{"displayName": "Eng Team"},
						},
					}},
				})
				return
			}
			http.NotFound(w, r)

		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	acct := state.Account{ID: "acct-od-disc", Provider: "onedrive", CredentialKey: "cred-od-disc"}
	if err := vault.Set(acct.CredentialKey, credentials.Credentials{
		TokenJSON: testTokenJSON("od-tok", time.Now().Add(time.Hour)),
	}); err != nil {
		t.Fatalf("vault.Set: %v", err)
	}

	mgr, err := NewManager(ManagerOptions{Credentials: vault})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	mgr.oneDriveGraphBase = func(string) string { return srv.URL }
	mgr.oneDriveHTTPClient = srv.Client()

	sites, err := mgr.SearchSites(ctx, acct, "eng team")
	if err != nil {
		t.Fatalf("SearchSites: %v", err)
	}
	wantSites := []backend.RemoteSite{
		{
			ID:     "contoso.sharepoint.com,site-1,web-1",
			Name:   "Engineering Hub",
			WebURL: "https://contoso.sharepoint.com/sites/eng",
		},
		{
			ID:     "contoso.sharepoint.com,site-2,web-2",
			Name:   "Eng Ops",
			WebURL: "https://contoso.sharepoint.com/sites/eng-ops",
		},
	}
	if !slices.Equal(sites, wantSites) {
		t.Fatalf("SearchSites =\n%+v\nwant:\n%+v", sites, wantSites)
	}
	mu.Lock()
	gotSearchQuery := siteSearchQuery
	mu.Unlock()
	if !strings.Contains(gotSearchQuery, "search=eng+team") {
		t.Fatalf("expected URL-escaped search query, got %q", gotSearchQuery)
	}

	siteDrives, err := mgr.ListDrives(ctx, acct, "contoso.sharepoint.com,site-1,web-1")
	if err != nil {
		t.Fatalf("ListDrives(siteID): %v", err)
	}
	wantSiteDrives := []backend.RemoteDrive{{
		ID:        "drv-site-lib-1",
		DriveType: "documentLibrary",
		Name:      "Specs",
		WebURL:    "https://contoso.sharepoint.com/sites/eng/Specs",
		Owner:     "Eng Team",
		IsShared:  true,
	}}
	if !slices.Equal(siteDrives, wantSiteDrives) {
		t.Fatalf("ListDrives(siteID) =\n%+v\nwant:\n%+v", siteDrives, wantSiteDrives)
	}

	drives, err := mgr.ListDrives(ctx, acct, "")
	if err != nil {
		t.Fatalf("ListDrives(\"\"): %v", err)
	}
	wantDrives := []backend.RemoteDrive{
		{
			ID:        "drv-me-1",
			DriveType: "business",
			Name:      "OneDrive",
			WebURL:    "https://contoso-my.sharepoint.com/personal/alice",
			Owner:     "Alice",
			IsDefault: true,
		},
		{
			ID:        "drv-secondary-2",
			DriveType: "business",
			Name:      "Archive Vault",
		},
		{
			ID:        "drv-sp-root-1",
			DriveType: "documentLibrary",
			Name:      "Documents",
			WebURL:    "https://contoso.sharepoint.com/Shared%20Documents",
			IsShared:  true,
		},
		{
			ID:        "drv-followed-1",
			DriveType: "documentLibrary",
			Name:      "Team Wiki",
			IsShared:  true,
		},
		{
			ID:        "",
			DriveType: "shared_with_me",
			Name:      "Shared with me",
			IsShared:  true,
		},
	}
	if !slices.Equal(drives, wantDrives) {
		t.Fatalf("ListDrives(\"\") =\n%+v\nwant:\n%+v", drives, wantDrives)
	}
	mu.Lock()
	numFollowedQueried := len(followedSiteReqs)
	mu.Unlock()
	if numFollowedQueried != 20 {
		t.Fatalf("expected followedSites queries capped at 20, got %d", numFollowedQueried)
	}

	// Best-effort SharePoint skip on 403/404 without failing primary drives.
	denySharePoint.Store(true)
	degraded, err := mgr.ListDrives(ctx, acct, "")
	if err != nil {
		t.Fatalf("ListDrives with 403/404 SharePoint sites should succeed, got %v", err)
	}
	wantDegraded := []backend.RemoteDrive{
		wantDrives[0],
		wantDrives[1],
		wantDrives[4],
	}
	if !slices.Equal(degraded, wantDegraded) {
		t.Fatalf("degraded ListDrives =\n%+v\nwant:\n%+v", degraded, wantDegraded)
	}
	denySharePoint.Store(false)

	force401.Store(true)
	if _, err := mgr.ListDrives(ctx, acct, ""); !errors.Is(err, backend.ErrAuthRequired) {
		t.Fatalf("expected ErrAuthRequired on 401, got %v", err)
	}
	force401.Store(false)

	force429.Store(true)
	_, err = mgr.SearchSites(ctx, acct, "eng")
	var rlErr *backend.ErrRateLimit
	if !errors.As(err, &rlErr) || rlErr.RetryAfter != 7*time.Second {
		t.Fatalf("expected ErrRateLimit(7s) on 429, got %v", err)
	}
}

func TestOneDrivePinnedSharedFolderSkipsDriveProbe(t *testing.T) {
	vault, _, rcloneConfPath := openTestVault(t)
	defer assertNoRcloneConf(t, rcloneConfPath)
	ctx := context.Background()

	var (
		mu             sync.Mutex
		requestedPaths []string
	)

	odSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		requestedPaths = append(requestedPaths, r.URL.Path)
		mu.Unlock()

		switch r.URL.Path {
		case "/v1.0/drives/sharer-drv-1", "/v1.0/me/drive", "/v1.0/drives/sharer-drv-1/root":
			t.Errorf("unexpected drive probe request to %s", r.URL.Path)
			http.Error(w, "drive probe forbidden", http.StatusForbidden)
		case "/v1.0/drives/sharer-drv-1/items/folder-item-9/children":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"value": []map[string]any{{
					"id":   "child-file-9",
					"name": "pinned.txt",
					"size": 12,
					"file": map[string]any{},
				}},
			})
		case "/v1.0/drives/sharer-drv-1/items/folder-item-10/children":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"value": []map[string]any{{
					"id":   "child-file-10",
					"name": "other-pinned.txt",
					"size": 7,
					"file": map[string]any{},
				}},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer odSrv.Close()

	acct := state.Account{ID: "acct-od-pin", Provider: "onedrive", CredentialKey: "cred-od-pin"}
	if err := vault.Set(acct.CredentialKey, credentials.Credentials{
		TokenJSON: testTokenJSON("od-pin-tok", time.Now().Add(time.Hour)),
		Extra: map[string]string{
			"tenant_url":         odSrv.URL,
			"tenant_api_version": "v1.0",
		},
	}); err != nil {
		t.Fatalf("vault.Set: %v", err)
	}

	mgr, err := NewManager(ManagerOptions{Credentials: vault})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	mgr.oneDriveGraphBase = func(string) string { return odSrv.URL }
	mgr.oneDriveHTTPClient = odSrv.Client()

	st1, err := mgr.StoreFor(ctx, acct, state.Mapping{
		ID:              "map-pinned-1",
		AccountID:       acct.ID,
		RemoteDriveID:   "sharer-drv-1",
		RemoteDriveType: "personal",
		RemoteRootID:    "folder-item-9",
	})
	if err != nil {
		t.Fatalf("StoreFor(pinned 1): %v", err)
	}

	entries1, err := st1.(backend.DirLister).ListDir(ctx, "")
	if err != nil {
		t.Fatalf("ListDir(pinned 1): %v", err)
	}
	if len(entries1) != 1 || entries1[0].RelPath != "pinned.txt" {
		t.Fatalf("unexpected entries from pinned shared folder: %+v", entries1)
	}

	st2, err := mgr.StoreFor(ctx, acct, state.Mapping{
		ID:              "map-pinned-2",
		AccountID:       acct.ID,
		RemoteDriveID:   "sharer-drv-1",
		RemoteDriveType: "personal",
		RemoteRootID:    "folder-item-10",
	})
	if err != nil {
		t.Fatalf("StoreFor(pinned 2): %v", err)
	}
	if st1 == st2 {
		t.Fatalf("expected distinct cached stores for distinct RemoteRootID values")
	}
	entries2, err := st2.(backend.DirLister).ListDir(ctx, "")
	if err != nil {
		t.Fatalf("ListDir(pinned 2): %v", err)
	}
	if len(entries2) != 1 || entries2[0].RelPath != "other-pinned.txt" {
		t.Fatalf("unexpected entries from pinned shared folder 2: %+v", entries2)
	}

	mu.Lock()
	paths := slices.Clone(requestedPaths)
	mu.Unlock()
	for _, p := range paths {
		if p == "/v1.0/drives/sharer-drv-1" || p == "/v1.0/me/drive" || p == "/v1.0/drives/sharer-drv-1/root" {
			t.Fatalf("unexpected drive probe path recorded: %v", paths)
		}
	}
	if !slices.Contains(paths, "/v1.0/drives/sharer-drv-1/items/folder-item-9/children") {
		t.Fatalf("expected direct children call for folder-item-9, got %v", paths)
	}
}

func TestOneDriveSharedStore(t *testing.T) {
	vault, vaultPath, rcloneConfPath := openTestVault(t)
	defer assertNoRcloneConf(t, rcloneConfPath)

	baseCtx, ci := rclonefs.AddConfig(context.Background())
	ci.InsecureSkipVerify = true

	t1 := time.Date(2026, 12, 20, 14, 15, 16, 0, time.UTC)
	t2 := t1.Add(2 * time.Minute)

	const archiveSize = 192 * 1024
	archivePayload := make([]byte, archiveSize)
	for i := range archivePayload {
		archivePayload[i] = byte((i*17 + 3) % 251)
	}
	archiveSum := sha256.Sum256(archivePayload)
	archiveSHA := hex.EncodeToString(archiveSum[:])

	reportBytes := []byte("onedrive-shared-folder-report-content")
	reportSum := sha256.Sum256(reportBytes)
	_ = reportSum

	quickXorRaw := []byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20}
	quickXorB64 := base64.StdEncoding.EncodeToString(quickXorRaw)

	var (
		mu                sync.Mutex
		sharedWithMeCalls atomic.Int32
		itemStatCalls     = make(map[string]int)
		childFolderCalls  atomic.Int32
		dropsRemaining    int
		dropAt            int
		ignoreRange       bool
		driftAfterDrop    bool
		curArchiveTime    = t1
		curArchiveData    = archivePayload
		rangeHeaders      []string
		cdnDropsRemaining int
		cdnDropAt         int
		cdnRangeHeaders   []string
		cdnAuthHeaders    []string
	)

	var cdnSrv *httptest.Server
	cdnSrv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if auth := r.Header.Get("Authorization"); auth != "" {
			mu.Lock()
			cdnAuthHeaders = append(cdnAuthHeaders, auth)
			mu.Unlock()
			http.Error(w, "Authorization header must not be sent to pre-auth CDN", http.StatusUnauthorized)
			return
		}
		switch r.URL.Path {
		case "/hop1":
			http.Redirect(w, r, cdnSrv.URL+"/blob?tempauth=preauth-tok", http.StatusFound)
			return
		case "/blob":
			if r.URL.Query().Get("tempauth") != "preauth-tok" {
				http.Error(w, "missing tempauth", http.StatusForbidden)
				return
			}
			mu.Lock()
			rng := r.Header.Get("Range")
			if rng != "" {
				cdnRangeHeaders = append(cdnRangeHeaders, rng)
			}
			shouldDrop := cdnDropsRemaining > 0
			if shouldDrop {
				cdnDropsRemaining--
			}
			dAt := cdnDropAt
			mu.Unlock()

			start := 0
			end := len(archivePayload) - 1
			status := http.StatusOK
			if rng != "" {
				if _, err := fmt.Sscanf(rng, "bytes=%d-%d", &start, &end); err != nil {
					if _, err2 := fmt.Sscanf(rng, "bytes=%d-", &start); err2 != nil {
						http.Error(w, "bad range", http.StatusRequestedRangeNotSatisfiable)
						return
					}
					end = len(archivePayload) - 1
				}
				if start < 0 || start >= len(archivePayload) || end >= len(archivePayload) || start > end {
					http.Error(w, "range out of bounds", http.StatusRequestedRangeNotSatisfiable)
					return
				}
				status = http.StatusPartialContent
			}
			slice := archivePayload[start : end+1]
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
					_, _ = fmt.Fprintf(buf, "HTTP/1.1 206 Partial Content\r\nContent-Length: %d\r\nContent-Range: bytes %d-%d/%d\r\n\r\n", len(slice), start, end, len(archivePayload))
				} else {
					_, _ = fmt.Fprintf(buf, "HTTP/1.1 200 OK\r\nContent-Length: %d\r\nAccept-Ranges: bytes\r\n\r\n", len(slice))
				}
				_, _ = buf.Write(slice[:cut])
				_ = buf.Flush()
				return
			}
			if status == http.StatusPartialContent {
				w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(archivePayload)))
			}
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(slice)))
			w.WriteHeader(status)
			_, _ = w.Write(slice)
		default:
			http.NotFound(w, r)
		}
	}))
	defer cdnSrv.Close()

	var apiTLS *httptest.Server
	apiTLS = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1.0/me/drive/sharedWithMe":
			sharedWithMeCalls.Add(1)
			w.Header().Set("Content-Type", "application/json")
			switch r.URL.Query().Get("$skiptoken") {
			case "":
				_ = json.NewEncoder(w).Encode(map[string]any{
					"@odata.nextLink": apiTLS.URL + "/v1.0/me/drive/sharedWithMe?$skiptoken=p2",
					"value": []map[string]any{
						{
							"id":   "onenote-pkg-1",
							"name": "TeamNotebook",
							"remoteItem": map[string]any{
								"id":      "remote-onenote-1",
								"name":    "TeamNotebook",
								"package": map[string]any{"type": "oneNote"},
								"parentReference": map[string]any{
									"driveId":   "drv-ro-1",
									"driveType": "business",
								},
							},
						},
						{
							"id":   "top-ro-dir",
							"name": "ReadOnlyTeam",
							"remoteItem": map[string]any{
								"id":                   "ro-dir-100",
								"name":                 "ReadOnlyTeam",
								"lastModifiedDateTime": t1.Format(time.RFC3339),
								"folder":               map[string]any{"childCount": 1},
								"parentReference": map[string]any{
									"driveId":   "drv-ro-1",
									"driveType": "business",
								},
								"shared": map[string]any{
									"owner": map[string]any{
										"user": map[string]any{"displayName": "Carol"},
									},
								},
								"permissions": []map[string]any{{"roles": []string{"read"}}},
							},
						},
						{
							// Missing remoteItem: falls back to top-level fields and sharerDriveType "personal".
							"id":                   "fallback-dir-200",
							"name":                 "Docs",
							"lastModifiedDateTime": t1.Format(time.RFC3339),
							"folder":               map[string]any{"childCount": 1},
							"parentReference": map[string]any{
								"driveId": "1122334455667788",
							},
							"shared": map[string]any{
								"owner": map[string]any{
									"user": map[string]any{"email": "dave@example.com"},
								},
							},
						},
						{
							// Duplicate name with different casing & business driveId prefix "b!" fallback.
							"id":   "dup-dir-300",
							"name": "docs",
							"remoteItem": map[string]any{
								"id":                   "b9998887-300",
								"name":                 "docs",
								"lastModifiedDateTime": t1.Format(time.RFC3339),
								"folder":               map[string]any{"childCount": 1},
								"parentReference": map[string]any{
									"driveId": "b!corp-drive-xyz",
								},
							},
						},
					},
				})
			case "p2":
				_ = json.NewEncoder(w).Encode(map[string]any{
					"value": []map[string]any{
						{
							"id":   "untouched-dir",
							"name": "UntouchedDir",
							"remoteItem": map[string]any{
								"id":                   "untouched-999",
								"name":                 "UntouchedDir",
								"lastModifiedDateTime": t1.Format(time.RFC3339),
								"folder":               map[string]any{"childCount": 5},
								"parentReference": map[string]any{
									"driveId":   "drv-untouched",
									"driveType": "personal",
								},
							},
						},
						{
							"id":   "top-readme-1",
							"name": "README.md",
							"remoteItem": map[string]any{
								"id":                   "1a2b3c4d-file",
								"name":                 "README.md",
								"size":                 15,
								"lastModifiedDateTime": t1.Format(time.RFC3339),
								"file": map[string]any{
									"hashes": map[string]any{"quickXorHash": quickXorB64},
								},
								"parentReference": map[string]any{
									"driveId":   "drv-files-1",
									"driveType": "personal",
								},
								"permissions": []map[string]any{{"roles": []string{"read"}}},
							},
						},
						{
							"id":   "top-readme-2",
							"name": "readme.md",
							"remoteItem": map[string]any{
								"id":                   "9f8e7d6c-file",
								"name":                 "readme.md",
								"size":                 25,
								"lastModifiedDateTime": t1.Format(time.RFC3339),
								"file":                 map[string]any{},
								"parentReference": map[string]any{
									"driveId":   "drv-files-1",
									"driveType": "personal",
								},
							},
						},
						{
							"id":   "top-archive",
							"name": "archive.bin",
							"remoteItem": map[string]any{
								"id":                   "archive-file-1",
								"name":                 "archive.bin",
								"size":                 len(archivePayload),
								"lastModifiedDateTime": t1.Format(time.RFC3339),
								"file": map[string]any{
									"hashes": map[string]any{"sha256Hash": archiveSHA},
								},
								"parentReference": map[string]any{
									"driveId":   "drv-files-1",
									"driveType": "personal",
								},
							},
						},
						{
							"id":   "top-empty",
							"name": "empty.txt",
							"remoteItem": map[string]any{
								"id":                   "empty-file-1",
								"name":                 "empty.txt",
								"size":                 0,
								"lastModifiedDateTime": t1.Format(time.RFC3339),
								"file":                 map[string]any{},
								"parentReference": map[string]any{
									"driveId":   "drv-files-1",
									"driveType": "personal",
								},
							},
						},
						{
							"id":   "top-cdn",
							"name": "cdn-redirect.bin",
							"remoteItem": map[string]any{
								"id":                   "cdn-file-1",
								"name":                 "cdn-redirect.bin",
								"size":                 len(archivePayload),
								"lastModifiedDateTime": t1.Format(time.RFC3339),
								"file": map[string]any{
									"hashes": map[string]any{"sha256Hash": archiveSHA},
								},
								"parentReference": map[string]any{
									"driveId":   "drv-files-1",
									"driveType": "personal",
								},
							},
						},
					},
				})
			}

		// UntouchedDir must NEVER be traversed in ListTargets.
		case strings.HasPrefix(r.URL.Path, "/v1.0/drives/drv-untouched/"):
			t.Errorf("unselected UntouchedDir must never be accessed: %s", r.URL.Path)
			http.Error(w, "unexpected access", http.StatusInternalServerError)

		// Child folder delegation for ReadOnlyTeam (ro-dir-100).
		case r.Method == http.MethodGet && r.URL.Path == "/v1.0/drives/drv-ro-1/items/ro-dir-100/children":
			childFolderCalls.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"value": []map[string]any{{
					"id":                   "ro-sub-1",
					"name":                 "sub",
					"lastModifiedDateTime": t1.Format(time.RFC3339),
					"folder":               map[string]any{"childCount": 1},
					"parentReference":      map[string]any{"driveId": "drv-ro-1", "id": "ro-dir-100"},
				}},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/v1.0/drives/drv-ro-1/items/ro-sub-1/children":
			childFolderCalls.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"value": []map[string]any{{
					"id":                   "ro-report-1",
					"name":                 "report.txt",
					"size":                 len(reportBytes),
					"lastModifiedDateTime": t1.Format(time.RFC3339),
					"parentReference":      map[string]any{"driveId": "drv-ro-1", "id": "ro-sub-1"},
					"file": map[string]any{
						"hashes": map[string]any{"quickXorHash": quickXorB64},
					},
				}},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/v1.0/drives/drv-ro-1/items/ro-dir-100:/sub":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":                   "ro-sub-1",
				"name":                 "sub",
				"lastModifiedDateTime": t1.Format(time.RFC3339),
				"folder":               map[string]any{"childCount": 1},
				"parentReference":      map[string]any{"driveId": "drv-ro-1", "id": "ro-dir-100"},
			})
		case r.Method == http.MethodGet && (r.URL.Path == "/v1.0/drives/drv-ro-1/items/ro-sub-1:/report.txt" ||
			r.URL.Path == "/v1.0/drives/drv-ro-1/items/ro-dir-100:/sub/report.txt" ||
			r.URL.Path == "/v1.0/drives/drv-ro-1/root:/sub/report.txt"):
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":                   "ro-report-1",
				"name":                 "report.txt",
				"size":                 len(reportBytes),
				"lastModifiedDateTime": t1.Format(time.RFC3339),
				"parentReference":      map[string]any{"driveId": "drv-ro-1", "id": "ro-sub-1"},
				"file": map[string]any{
					"hashes": map[string]any{"quickXorHash": quickXorB64},
				},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/v1.0/drives/drv-ro-1/items/ro-report-1/content":
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(reportBytes)))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(reportBytes)

		// Targeted children/items for Docs [fallback] (1122334455667788 / fallback-dir-200).
		case r.Method == http.MethodGet && r.URL.Path == "/v1.0/drives/1122334455667788/items/fallback-dir-200/children":
			mu.Lock()
			itemStatCalls[r.URL.Path]++
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"value": []map[string]any{{
					"id":                   "fb-sub-1",
					"name":                 "sub",
					"lastModifiedDateTime": t1.Format(time.RFC3339),
					"folder":               map[string]any{"childCount": 2},
					"parentReference":      map[string]any{"driveId": "1122334455667788", "id": "fallback-dir-200"},
				}},
			})
		case r.Method == http.MethodGet && strings.TrimSuffix(r.URL.Path, ":") == "/v1.0/drives/1122334455667788/items/fallback-dir-200:/sub":
			mu.Lock()
			itemStatCalls["/v1.0/drives/1122334455667788/items/fallback-dir-200:/sub"]++
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":                   "fb-sub-1",
				"name":                 "sub",
				"lastModifiedDateTime": t1.Format(time.RFC3339),
				"folder":               map[string]any{"childCount": 2},
				"parentReference":      map[string]any{"driveId": "1122334455667788", "id": "fallback-dir-200"},
			})
		case r.Method == http.MethodGet && (strings.TrimSuffix(r.URL.Path, ":") == "/v1.0/drives/1122334455667788/items/fb-sub-1:/a.txt" || strings.TrimSuffix(r.URL.Path, ":") == "/v1.0/drives/1122334455667788/items/fallback-dir-200:/sub/a.txt"):
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":                   "fb-a-1",
				"name":                 "a.txt",
				"size":                 5,
				"lastModifiedDateTime": t1.Format(time.RFC3339),
				"parentReference":      map[string]any{"driveId": "1122334455667788", "id": "fb-sub-1"},
				"file":                 map[string]any{},
			})
		case r.Method == http.MethodGet && (strings.TrimSuffix(r.URL.Path, ":") == "/v1.0/drives/1122334455667788/items/fb-sub-1:/b.txt" || strings.TrimSuffix(r.URL.Path, ":") == "/v1.0/drives/1122334455667788/items/fallback-dir-200:/sub/b.txt"):
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":                   "fb-b-1",
				"name":                 "b.txt",
				"size":                 6,
				"lastModifiedDateTime": t1.Format(time.RFC3339),
				"parentReference":      map[string]any{"driveId": "1122334455667788", "id": "fb-sub-1"},
				"file":                 map[string]any{},
			})

		// Standalone file Stat + Download endpoints.
		case r.Method == http.MethodGet && r.URL.Path == "/v1.0/drives/drv-files-1/items/1a2b3c4d-file":
			mu.Lock()
			itemStatCalls[r.URL.Path]++
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":                   "1a2b3c4d-file",
				"name":                 "README.md",
				"size":                 15,
				"lastModifiedDateTime": t1.Format(time.RFC3339),
				"file": map[string]any{
					"hashes": map[string]any{"quickXorHash": quickXorB64},
				},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/v1.0/drives/drv-files-1/items/empty-file-1":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":                   "empty-file-1",
				"name":                 "empty.txt",
				"size":                 0,
				"lastModifiedDateTime": t1.Format(time.RFC3339),
				"file":                 map[string]any{},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/v1.0/drives/drv-files-1/items/empty-file-1/content":
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodGet && r.URL.Path == "/v1.0/drives/drv-files-1/items/archive-file-1":
			mu.Lock()
			mt := curArchiveTime
			data := curArchiveData
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":                   "archive-file-1",
				"name":                 "archive.bin",
				"size":                 len(data),
				"lastModifiedDateTime": mt.Format(time.RFC3339),
				"file": map[string]any{
					"hashes": map[string]any{"sha256Hash": archiveSHA},
				},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/v1.0/drives/drv-files-1/items/archive-file-1/content":
			mu.Lock()
			data := curArchiveData
			rng := r.Header.Get("Range")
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
					curArchiveTime = t2
					curArchiveData = append(bytes.Clone(archivePayload), []byte("-drifted")...)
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

		case r.Method == http.MethodGet && r.URL.Path == "/v1.0/drives/drv-files-1/items/cdn-file-1":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":                   "cdn-file-1",
				"name":                 "cdn-redirect.bin",
				"size":                 len(archivePayload),
				"lastModifiedDateTime": t1.Format(time.RFC3339),
				"file": map[string]any{
					"hashes": map[string]any{"sha256Hash": archiveSHA},
				},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/v1.0/drives/drv-files-1/items/cdn-file-1/content":
			if r.Header.Get("Authorization") != "Bearer od-swm-tok" {
				http.Error(w, "unauthorized graph content request", http.StatusUnauthorized)
				return
			}
			http.Redirect(w, r, cdnSrv.URL+"/hop1", http.StatusFound)

		default:
			http.NotFound(w, r)
		}
	}))
	defer apiTLS.Close()

	proxyAddr := startTLSRedirectConnectProxy(t, apiTLS.Listener.Addr().String())
	acct := state.Account{ID: "acct-od-swm", Provider: "onedrive", CredentialKey: "cred-od-swm"}
	if err := vault.Set(acct.CredentialKey, credentials.Credentials{
		TokenJSON:    testTokenJSON("od-swm-tok", time.Now().Add(time.Hour)),
		ProxyMode:    ProxyModeHTTP,
		ProxyAddress: proxyAddr,
		Extra: map[string]string{
			"tenant_url":         apiTLS.URL,
			"tenant_api_version": "v1.0",
		},
	}); err != nil {
		t.Fatalf("vault.Set: %v", err)
	}

	mgr, err := NewManager(ManagerOptions{Credentials: vault})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	mgr.oneDriveGraphBase = func(string) string { return apiTLS.URL }
	mgr.oneDriveHTTPClient = apiTLS.Client()

	st, err := mgr.StoreFor(baseCtx, acct, state.Mapping{
		ID:              "map-od-swm",
		AccountID:       acct.ID,
		RemoteDriveType: "shared_with_me",
	})
	if err != nil {
		t.Fatalf("StoreFor(shared_with_me): %v", err)
	}

	caps := st.Capabilities()
	if caps.SupportsChangeNotify || caps.CaseSensitive {
		t.Fatalf("unexpected OneDrive shared capabilities: %+v", caps)
	}
	if _, err := st.WatchChanges(baseCtx); err == nil {
		t.Fatalf("expected WatchChanges error on oneDriveSharedStore")
	}

	// 1. Top-level pagination, OneNote skip, disambiguation, and folder/file metadata.
	topEntries, err := st.(backend.DirLister).ListDir(baseCtx, "")
	if err != nil {
		t.Fatalf("ListDir(\"\"): %v", err)
	}
	byPath := make(map[string]backend.RemoteEntry, len(topEntries))
	var gotPaths []string
	for _, e := range topEntries {
		byPath[e.RelPath] = e
		gotPaths = append(gotPaths, e.RelPath)
	}
	wantPaths := []string{
		"Docs [fallback]",
		"README [1a2b3c4d].md",
		"ReadOnlyTeam",
		"UntouchedDir",
		"archive.bin",
		"cdn-redirect.bin",
		"docs [b9998887]",
		"empty.txt",
		"readme [9f8e7d6c].md",
	}
	if !slices.Equal(gotPaths, wantPaths) {
		t.Fatalf("top-level paths =\n%v\nwant:\n%v", gotPaths, wantPaths)
	}

	roDir := byPath["ReadOnlyTeam"]
	if !roDir.IsDir || !roDir.ReadOnly || roDir.Owner != "Carol" ||
		roDir.DriveID != "drv-ro-1" || roDir.DriveType != "business" || roDir.RootID != "ro-dir-100" {
		t.Fatalf("unexpected ReadOnlyTeam metadata: %+v", roDir)
	}
	fbDir := byPath["Docs [fallback]"]
	if !fbDir.IsDir || fbDir.Owner != "dave@example.com" ||
		fbDir.DriveID != "1122334455667788" || fbDir.DriveType != "personal" || fbDir.RootID != "fallback-dir-200" {
		t.Fatalf("unexpected Docs [fallback] metadata: %+v", fbDir)
	}
	bizFallbackDir := byPath["docs [b9998887]"]
	if !bizFallbackDir.IsDir || bizFallbackDir.DriveID != "b!corp-drive-xyz" ||
		bizFallbackDir.DriveType != "business" || bizFallbackDir.RootID != "b9998887-300" {
		t.Fatalf("unexpected docs [b9998887] business driveType fallback: %+v", bizFallbackDir)
	}

	// 2. Child folder delegation & caching.
	subDirEntries, err := st.(backend.DirLister).ListDir(baseCtx, "ReadOnlyTeam")
	if err != nil {
		t.Fatalf("ListDir(ReadOnlyTeam): %v", err)
	}
	if len(subDirEntries) != 1 || subDirEntries[0].RelPath != "ReadOnlyTeam/sub" || !subDirEntries[0].IsDir {
		t.Fatalf("unexpected ReadOnlyTeam ListDir: %+v", subDirEntries)
	}
	odStore := st.(*oneDriveSharedStore)
	odStore.mu.Lock()
	child1 := odStore.childStores["drv-ro-1#ro-dir-100"]
	odStore.mu.Unlock()
	if child1 == nil || !strings.HasPrefix(child1.rfs.String(), "OneDrive") {
		t.Fatalf("expected cached rclone onedrive *Store, got %+v", child1)
	}

	allRO, err := st.List(baseCtx, "ReadOnlyTeam")
	if err != nil {
		t.Fatalf("List(ReadOnlyTeam): %v", err)
	}
	var roPaths []string
	for _, e := range allRO {
		roPaths = append(roPaths, e.RelPath)
	}
	if !slices.Equal(roPaths, []string{"ReadOnlyTeam/sub", "ReadOnlyTeam/sub/report.txt"}) {
		t.Fatalf("List(ReadOnlyTeam) paths = %v", roPaths)
	}
	odStore.mu.Lock()
	child2 := odStore.childStores["drv-ro-1#ro-dir-100"]
	odStore.mu.Unlock()
	if child1 != child2 {
		t.Fatalf("expected cached child *Store reuse")
	}

	var dlChild bytes.Buffer
	dlChildEntry, err := st.Download(baseCtx, "ReadOnlyTeam/sub/report.txt", &dlChild, nil)
	if err != nil {
		t.Fatalf("Download(ReadOnlyTeam/sub/report.txt): %v", err)
	}
	if !bytes.Equal(dlChild.Bytes(), reportBytes) || dlChildEntry.RelPath != "ReadOnlyTeam/sub/report.txt" || !dlChildEntry.ReadOnly {
		t.Fatalf("unexpected child download: len=%d entry=%+v", dlChild.Len(), dlChildEntry)
	}
	if childFolderCalls.Load() == 0 {
		t.Fatalf("expected child folder calls")
	}

	// 3. Standalone file Stat + Download with HTTP Range resume & drift abort.
	readmeStat, err := st.Stat(baseCtx, "README [1a2b3c4d].md")
	if err != nil {
		t.Fatalf("Stat standalone file: %v", err)
	}
	wantQuickXorETag := "quickxor:" + hex.EncodeToString(quickXorRaw)
	if readmeStat.Size != 15 || readmeStat.ETag != wantQuickXorETag || !readmeStat.ReadOnly {
		t.Fatalf("unexpected standalone Stat: %+v", readmeStat)
	}

	t.Run("standalone download resumes across transient drops", func(t *testing.T) {
		mu.Lock()
		dropsRemaining = 2
		dropAt = 48 * 1024
		ignoreRange = false
		driftAfterDrop = false
		curArchiveTime = t1
		curArchiveData = archivePayload
		rangeHeaders = nil
		mu.Unlock()

		var buf bytes.Buffer
		var lastWritten int64
		got, err := st.Download(baseCtx, "archive.bin", &buf, func(written, total int64) {
			if written < lastWritten {
				t.Errorf("progress went backwards: %d -> %d", lastWritten, written)
			}
			lastWritten = written
		})
		if err != nil {
			t.Fatalf("Download(archive.bin): %v", err)
		}
		if !bytes.Equal(buf.Bytes(), archivePayload) || lastWritten != archiveSize || got.ContentHash != archiveSHA {
			t.Fatalf("standalone download mismatch: len=%d lastWritten=%d entry=%+v", buf.Len(), lastWritten, got)
		}
		mu.Lock()
		ranges := slices.Clone(rangeHeaders)
		mu.Unlock()
		wantRanges := []string{
			fmt.Sprintf("bytes=%d-%d", 48*1024, archiveSize-1),
			fmt.Sprintf("bytes=%d-%d", 96*1024, archiveSize-1),
		}
		if !slices.Equal(ranges, wantRanges) {
			t.Fatalf("Range headers = %v, want %v", ranges, wantRanges)
		}
	})

	t.Run("302 redirect strips Authorization and preserves Range across pre-auth CDN hops", func(t *testing.T) {
		mu.Lock()
		cdnDropsRemaining = 1
		cdnDropAt = 48 * 1024
		cdnRangeHeaders = nil
		cdnAuthHeaders = nil
		mu.Unlock()

		var buf bytes.Buffer
		got, err := st.Download(baseCtx, "cdn-redirect.bin", &buf, nil)
		if err != nil {
			t.Fatalf("Download(cdn-redirect.bin): %v", err)
		}
		if !bytes.Equal(buf.Bytes(), archivePayload) || got.ContentHash != archiveSHA {
			t.Fatalf("redirected download mismatch: len=%d entry=%+v", buf.Len(), got)
		}
		mu.Lock()
		authSeen := slices.Clone(cdnAuthHeaders)
		ranges := slices.Clone(cdnRangeHeaders)
		mu.Unlock()
		if len(authSeen) != 0 {
			t.Fatalf("CDN must never receive Authorization header, got %v", authSeen)
		}
		wantRanges := []string{fmt.Sprintf("bytes=%d-%d", 48*1024, archiveSize-1)}
		if !slices.Equal(ranges, wantRanges) {
			t.Fatalf("CDN Range headers = %v, want %v", ranges, wantRanges)
		}
	})

	t.Run("zero-byte standalone download emits (0, 0)", func(t *testing.T) {
		var buf bytes.Buffer
		var ticks [][2]int64
		if _, err := st.Download(baseCtx, "empty.txt", &buf, func(written, total int64) {
			ticks = append(ticks, [2]int64{written, total})
		}); err != nil {
			t.Fatalf("Download(empty.txt): %v", err)
		}
		if !slices.Equal(ticks, [][2]int64{{0, 0}}) {
			t.Fatalf("zero-byte ticks = %v, want [[0 0]]", ticks)
		}
	})

	t.Run("aborts on >3 drops, Range ignored, and size/mtime drift", func(t *testing.T) {
		mu.Lock()
		dropsRemaining = 4
		dropAt = 32 * 1024
		ignoreRange = false
		driftAfterDrop = false
		curArchiveTime = t1
		curArchiveData = archivePayload
		mu.Unlock()
		var buf bytes.Buffer
		if _, err := st.Download(baseCtx, "archive.bin", &buf, nil); !errors.Is(err, backend.ErrTransient) {
			t.Fatalf("expected ErrTransient after >3 drops, got %v", err)
		}

		mu.Lock()
		dropsRemaining = 1
		dropAt = 32 * 1024
		ignoreRange = true
		driftAfterDrop = false
		mu.Unlock()
		buf.Reset()
		if _, err := st.Download(baseCtx, "archive.bin", &buf, nil); !errors.Is(err, backend.ErrTransient) {
			t.Fatalf("expected ErrTransient when Range ignored, got %v", err)
		}

		mu.Lock()
		dropsRemaining = 1
		dropAt = 32 * 1024
		ignoreRange = false
		driftAfterDrop = true
		mu.Unlock()
		buf.Reset()
		if _, err := st.Download(baseCtx, "archive.bin", &buf, nil); !errors.Is(err, backend.ErrTransient) {
			t.Fatalf("expected ErrTransient on drift, got %v", err)
		}
	})

	// 4. ListTargets: empty targets = 0 calls; mixed-case ancestors deduped; UntouchedDir never scanned.
	tl := st.(backend.TargetedLister)
	beforeCalls := sharedWithMeCalls.Load()
	emptyGot, err := tl.ListTargets(baseCtx, "", nil)
	if err != nil {
		t.Fatalf("ListTargets(nil): %v", err)
	}
	if len(emptyGot) != 0 || sharedWithMeCalls.Load() != beforeCalls {
		t.Fatalf("expected zero calls on empty ListTargets, got entries=%+v", emptyGot)
	}

	mu.Lock()
	itemStatCalls = make(map[string]int)
	mu.Unlock()
	targetsGot, err := tl.ListTargets(baseCtx, "", []string{
		"Docs [fallback]/sub/a.txt",
		"docs [fallback]/sub/b.txt",
		"empty.txt",
		"missing.txt",
	})
	if err != nil {
		t.Fatalf("ListTargets: %v", err)
	}
	var targetPaths []string
	for _, e := range targetsGot {
		targetPaths = append(targetPaths, e.RelPath)
	}
	wantTargetPaths := []string{
		"Docs [fallback]",
		"Docs [fallback]/sub",
		"Docs [fallback]/sub/a.txt",
		"Docs [fallback]/sub/b.txt",
		"empty.txt",
	}
	if !slices.Equal(targetPaths, wantTargetPaths) {
		t.Fatalf("ListTargets paths = %v, want %v", targetPaths, wantTargetPaths)
	}
	mu.Lock()
	subChildrenCount := itemStatCalls["/v1.0/drives/1122334455667788/items/fallback-dir-200/children"]
	mu.Unlock()
	if subChildrenCount != 1 {
		t.Fatalf("expected case-insensitive ancestor \"sub\" to be Stat-ed once (children calls=%d), want 1", subChildrenCount)
	}

	// 5. Write permissions enforced as ErrPermissionDenied.
	if _, err := st.Mkdir(baseCtx, ""); !errors.Is(err, backend.ErrPermissionDenied) {
		t.Fatalf("Mkdir(\"\") = %v, want ErrPermissionDenied", err)
	}
	if _, err := st.Mkdir(baseCtx, "NewTop"); !errors.Is(err, backend.ErrPermissionDenied) {
		t.Fatalf("Mkdir(NewTop) = %v, want ErrPermissionDenied", err)
	}
	if _, err := st.Upload(baseCtx, "top.txt", strings.NewReader("x"), 1, t1, nil); !errors.Is(err, backend.ErrPermissionDenied) {
		t.Fatalf("Upload(top.txt) = %v, want ErrPermissionDenied", err)
	}
	if _, err := st.Upload(baseCtx, "ReadOnlyTeam/sub/x.txt", strings.NewReader("x"), 1, t1, nil); !errors.Is(err, backend.ErrPermissionDenied) {
		t.Fatalf("Upload into read-only shared folder = %v, want ErrPermissionDenied", err)
	}
	if err := st.Delete(baseCtx, "ReadOnlyTeam"); !errors.Is(err, backend.ErrPermissionDenied) {
		t.Fatalf("Delete(ReadOnlyTeam) = %v, want ErrPermissionDenied", err)
	}
	if _, err := st.Move(baseCtx, "ReadOnlyTeam/sub/report.txt", "Docs [fallback]/report.txt"); !errors.Is(err, backend.ErrPermissionDenied) {
		t.Fatalf("Move across shared roots = %v, want ErrPermissionDenied", err)
	}

	// 6. OAuth token refresh persistence + ProxyModeDirect isolation.
	t.Run("oauth refresh persists across discovery and shared store under ProxyModeDirect", func(t *testing.T) {
		t.Setenv("HTTP_PROXY", "http://127.0.0.1:1")
		t.Setenv("HTTPS_PROXY", "http://127.0.0.1:1")
		t.Setenv("ALL_PROXY", "socks5://127.0.0.1:1")

		const (
			oldTok = "od-expired-0"
			tok1   = "od-refreshed-1"
			ref1   = "od-rot-ref-1"
			tok2   = "od-refreshed-2"
			ref2   = "od-rot-ref-2"
			cid    = "byo-od-cid"
			csec   = "byo-od-csec"
		)

		var refreshStep atomic.Int32
		tokenSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			n := refreshStep.Add(1)
			w.Header().Set("Content-Type", "application/json")
			if n == 1 {
				_ = json.NewEncoder(w).Encode(map[string]any{
					"access_token":  tok1,
					"refresh_token": ref1,
					"token_type":    "Bearer",
					"expires_in":    3600,
				})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"access_token":  tok2,
				"refresh_token": ref2,
				"token_type":    "Bearer",
				"expires_in":    3600,
			})
		}))
		defer tokenSrv.Close()

		directCDNSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if auth := r.Header.Get("Authorization"); auth != "" {
				http.Error(w, "Authorization header leaked to direct CDN", http.StatusUnauthorized)
				return
			}
			w.Header().Set("Content-Length", "2")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("ok"))
		}))
		defer directCDNSrv.Close()

		directSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			switch r.URL.Path {
			case "/v1.0/me/drive":
				if r.Header.Get("Authorization") != "Bearer "+tok1 {
					http.Error(w, "unauthorized", http.StatusUnauthorized)
					return
				}
				_ = json.NewEncoder(w).Encode(map[string]any{"id": "drv-direct", "name": "OneDrive", "driveType": "personal"})
			case "/v1.0/me/drives":
				_ = json.NewEncoder(w).Encode(map[string]any{"value": []any{}})
			case "/v1.0/sites/root/drives", "/v1.0/me/followedSites":
				http.Error(w, `{"error":{"code":"accessDenied"}}`, http.StatusForbidden)
			case "/v1.0/me/drive/sharedWithMe":
				if r.Header.Get("Authorization") != "Bearer "+tok2 {
					http.Error(w, "unauthorized", http.StatusUnauthorized)
					return
				}
				_ = json.NewEncoder(w).Encode(map[string]any{
					"value": []map[string]any{{
						"id":   "item-direct-1",
						"name": "ok.txt",
						"remoteItem": map[string]any{
							"id":   "rem-direct-1",
							"name": "ok.txt",
							"size": 2,
							"file": map[string]any{},
							"parentReference": map[string]any{
								"driveId":   "drv-other",
								"driveType": "personal",
							},
						},
					}},
				})
			case "/v1.0/drives/drv-other/items/rem-direct-1":
				if r.Header.Get("Authorization") != "Bearer "+tok2 {
					http.Error(w, "unauthorized", http.StatusUnauthorized)
					return
				}
				_ = json.NewEncoder(w).Encode(map[string]any{
					"id":   "rem-direct-1",
					"name": "ok.txt",
					"size": 2,
					"file": map[string]any{},
				})
			case "/v1.0/drives/drv-other/items/rem-direct-1/content":
				if r.Header.Get("Authorization") != "Bearer "+tok2 {
					http.Error(w, "unauthorized", http.StatusUnauthorized)
					return
				}
				http.Redirect(w, r, directCDNSrv.URL+"/ok?tempauth=direct", http.StatusFound)
			default:
				http.NotFound(w, r)
			}
		}))
		defer directSrv.Close()

		dirAcct := state.Account{ID: "acct-od-dir", Provider: "onedrive", CredentialKey: "cred-od-dir"}
		if err := vault.Set(dirAcct.CredentialKey, credentials.Credentials{
			TokenJSON:    testTokenJSON(oldTok, time.Now().Add(-time.Hour)),
			ClientID:     cid,
			ClientSecret: csec,
			TokenURL:     tokenSrv.URL + "/token",
			ProxyMode:    ProxyModeDirect,
		}); err != nil {
			t.Fatalf("vault.Set: %v", err)
		}

		dirMgr, err := NewManager(ManagerOptions{Credentials: vault})
		if err != nil {
			t.Fatalf("NewManager: %v", err)
		}
		dirMgr.oneDriveGraphBase = func(string) string { return directSrv.URL }

		if _, err := dirMgr.ListDrives(context.Background(), dirAcct, ""); err != nil {
			t.Fatalf("ListDrives(ProxyModeDirect + refresh): %v", err)
		}

		reopened1, err := credentials.OpenVault(vaultPath, credentials.NewEnvKeyProvider("INSYNC_ALT_MASTER_KEY", nil))
		if err != nil {
			t.Fatalf("OpenVault 1: %v", err)
		}
		c1, err := reopened1.Get(dirAcct.CredentialKey)
		if err != nil {
			t.Fatalf("reopened1.Get: %v", err)
		}
		var o1 oauth2.Token
		_ = json.Unmarshal([]byte(c1.TokenJSON), &o1)
		if o1.AccessToken != tok1 || o1.RefreshToken != ref1 {
			t.Fatalf("persisted token 1 = (%q, %q), want (%q, %q)", o1.AccessToken, o1.RefreshToken, tok1, ref1)
		}

		c1.TokenJSON = testTokenJSON(tok1, time.Now().Add(-time.Hour))
		if err := vault.Set(dirAcct.CredentialKey, c1); err != nil {
			t.Fatalf("vault.Set expired 2: %v", err)
		}
		dirStore, err := dirMgr.StoreFor(context.Background(), dirAcct, state.Mapping{
			ID:              "map-od-direct",
			AccountID:       dirAcct.ID,
			RemoteDriveType: "shared_with_me",
		})
		if err != nil {
			t.Fatalf("StoreFor(direct): %v", err)
		}
		gotDirEntries, err := dirStore.(backend.DirLister).ListDir(context.Background(), "")
		if err != nil {
			t.Fatalf("ListDir(direct): %v", err)
		}
		if len(gotDirEntries) != 1 || gotDirEntries[0].RelPath != "ok.txt" {
			t.Fatalf("unexpected direct sharedWithMe entries: %+v", gotDirEntries)
		}
		var directDL bytes.Buffer
		if _, err := dirStore.Download(context.Background(), "ok.txt", &directDL, nil); err != nil {
			t.Fatalf("Download(ok.txt under ProxyModeDirect with 302 redirect): %v", err)
		}
		if directDL.String() != "ok" {
			t.Fatalf("direct redirected download = %q, want %q", directDL.String(), "ok")
		}

		reopened2, err := credentials.OpenVault(vaultPath, credentials.NewEnvKeyProvider("INSYNC_ALT_MASTER_KEY", nil))
		if err != nil {
			t.Fatalf("OpenVault 2: %v", err)
		}
		c2, err := reopened2.Get(dirAcct.CredentialKey)
		if err != nil {
			t.Fatalf("reopened2.Get: %v", err)
		}
		var o2 oauth2.Token
		_ = json.Unmarshal([]byte(c2.TokenJSON), &o2)
		if o2.AccessToken != tok2 || o2.RefreshToken != ref2 {
			t.Fatalf("persisted token 2 = (%q, %q), want (%q, %q)", o2.AccessToken, o2.RefreshToken, tok2, ref2)
		}

		rawVault, err := os.ReadFile(vaultPath)
		if err != nil {
			t.Fatalf("ReadFile vault: %v", err)
		}
		for _, secret := range []string{oldTok, tok1, ref1, tok2, ref2, csec} {
			if bytes.Contains(rawVault, []byte(secret)) {
				t.Fatalf("vault file leaks plaintext secret %q", secret)
			}
		}
	})
}
