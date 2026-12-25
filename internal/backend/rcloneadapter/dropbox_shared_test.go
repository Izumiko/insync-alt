package rcloneadapter

import (
	"bytes"
	"context"
	"crypto/sha256"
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

func dropboxContentHashHex(data []byte) string {
	// Dropbox content_hash: SHA-256 of concatenated SHA-256s of 4 MiB blocks.
	const blockSize = 4 * 1024 * 1024
	overall := sha256.New()
	if len(data) == 0 {
		sum := sha256.Sum256(nil)
		_, _ = overall.Write(sum[:])
	} else {
		for off := 0; off < len(data); off += blockSize {
			end := off + blockSize
			if end > len(data) {
				end = len(data)
			}
			sum := sha256.Sum256(data[off:end])
			_, _ = overall.Write(sum[:])
		}
	}
	return hex.EncodeToString(overall.Sum(nil))
}

func TestDropboxListDrives_TeamAndSharedFolders(t *testing.T) {
	vault, _, rcloneConfPath := openTestVault(t)
	defer assertNoRcloneConf(t, rcloneConfPath)
	ctx := context.Background()

	var isTeamAcct atomic.Bool
	isTeamAcct.Store(true)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer dbx-tok" {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error_summary":"invalid_access_token/","error":{".tag":"invalid_access_token"}}`))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/2/users/get_current_account":
			rootInfo := map[string]any{
				".tag":              "user",
				"root_namespace_id": "ns-home-1",
				"home_namespace_id": "ns-home-1",
			}
			if isTeamAcct.Load() {
				rootInfo = map[string]any{
					".tag":              "team",
					"root_namespace_id": "ns-team-99",
					"home_namespace_id": "ns-home-1",
					"home_path":         "/Alice",
				}
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"account_id":    "dbid:alice",
				"name":          map[string]any{"display_name": "Alice Smith"},
				"email":         "alice@example.com",
				"email_verified": true,
				"disabled":      false,
				"locale":        "en",
				"referral_link": "https://db.tt/ref",
				"is_paired":     false,
				"account_type":  map[string]any{".tag": "business"},
				"root_info":     rootInfo,
			})

		case "/2/sharing/list_folders":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"cursor": "fold-cur-2",
				"entries": []map[string]any{
					{
						"access_type":           map[string]any{".tag": "viewer"},
						"is_inside_team_folder": false,
						"is_team_folder":        false,
						"owner_display_names":   []string{"Bob"},
						"name":                  "DesignReadOnly",
						"policy": map[string]any{
							"acl_update_policy":  map[string]any{".tag": "owner"},
							"shared_link_policy": map[string]any{".tag": "anyone"},
						},
						"preview_url":      "https://www.dropbox.com/scl/fo/sf1",
						"shared_folder_id": "sf-1",
						"time_invited":     "2026-12-20T10:00:00Z",
					},
					{
						"access_type":           map[string]any{".tag": "viewer_no_comment"},
						"is_inside_team_folder": false,
						"is_team_folder":        false,
						"owner_team":            map[string]any{"id": "t1", "name": "Ops Team"},
						"name":                  "SpecsStrictRO",
						"policy": map[string]any{
							"acl_update_policy":  map[string]any{".tag": "owner"},
							"shared_link_policy": map[string]any{".tag": "anyone"},
						},
						"preview_url":      "https://www.dropbox.com/scl/fo/sf2",
						"shared_folder_id": "sf-2",
						"time_invited":     "2026-12-20T10:00:00Z",
					},
				},
			})

		case "/2/sharing/list_folders/continue":
			var req struct {
				Cursor string `json:"cursor"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			if req.Cursor != "fold-cur-2" {
				http.Error(w, "bad cursor", http.StatusBadRequest)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"entries": []map[string]any{{
					"access_type":           map[string]any{".tag": "editor"},
					"is_inside_team_folder": false,
					"is_team_folder":        false,
					"owner_display_names":   []string{"Carol"},
					"name":                  "CollabFolder",
					"policy": map[string]any{
						"acl_update_policy":  map[string]any{".tag": "owner"},
						"shared_link_policy": map[string]any{".tag": "anyone"},
					},
					"preview_url":      "https://www.dropbox.com/scl/fo/sf3",
					"shared_folder_id": "sf-3",
					"time_invited":     "2026-12-20T10:00:00Z",
				}},
			})

		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	acct := state.Account{ID: "acct-dbx-disc", Provider: "dropbox", CredentialKey: "cred-dbx-disc"}
	if err := vault.Set(acct.CredentialKey, credentials.Credentials{
		TokenJSON: testTokenJSON("dbx-tok", time.Now().Add(time.Hour)),
	}); err != nil {
		t.Fatalf("vault.Set: %v", err)
	}

	mgr, err := NewManager(ManagerOptions{Credentials: vault})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	mgr.dropboxURLGenerator = func(hostType, namespace, route string) string {
		return fmt.Sprintf("%s/2/%s/%s", srv.URL, namespace, route)
	}
	mgr.dropboxHTTPClient = srv.Client()

	drives, err := mgr.ListDrives(ctx, acct, "")
	if err != nil {
		t.Fatalf("ListDrives(team dropbox): %v", err)
	}
	wantTeam := []backend.RemoteDrive{
		{ID: "", DriveType: "", Name: "Personal", Owner: "Alice Smith", IsDefault: true},
		{ID: "ns-team-99", DriveType: "dropbox_namespace", Name: "Team Space", IsShared: true},
		{ID: "sf-1", DriveType: "dropbox_namespace", Name: "DesignReadOnly", WebURL: "https://www.dropbox.com/scl/fo/sf1", Owner: "Bob", ReadOnly: true, IsShared: true},
		{ID: "sf-2", DriveType: "dropbox_namespace", Name: "SpecsStrictRO", WebURL: "https://www.dropbox.com/scl/fo/sf2", Owner: "Ops Team", ReadOnly: true, IsShared: true},
		{ID: "sf-3", DriveType: "dropbox_namespace", Name: "CollabFolder", WebURL: "https://www.dropbox.com/scl/fo/sf3", Owner: "Carol", ReadOnly: false, IsShared: true},
		{ID: "", DriveType: "shared_with_me", Name: "Shared with me", IsShared: true},
	}
	if !slices.Equal(drives, wantTeam) {
		t.Fatalf("ListDrives(team) =\n%+v\nwant:\n%+v", drives, wantTeam)
	}

	isTeamAcct.Store(false)
	personalDrives, err := mgr.ListDrives(ctx, acct, "")
	if err != nil {
		t.Fatalf("ListDrives(personal dropbox): %v", err)
	}
	wantPersonal := []backend.RemoteDrive{
		wantTeam[0],
		wantTeam[2],
		wantTeam[3],
		wantTeam[4],
		wantTeam[5],
	}
	if !slices.Equal(personalDrives, wantPersonal) {
		t.Fatalf("ListDrives(personal) =\n%+v\nwant:\n%+v", personalDrives, wantPersonal)
	}
}

func TestDropboxSharedStore_SDKReceivedFilesAndNamespaceFolders(t *testing.T) {
	vault, vaultPath, rcloneConfPath := openTestVault(t)
	defer assertNoRcloneConf(t, rcloneConfPath)

	baseCtx, ci := rclonefs.AddConfig(context.Background())
	ci.InsecureSkipVerify = true

	tInvited := time.Date(2026, 12, 18, 9, 30, 0, 0, time.UTC)
	tModified := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)

	const archiveSize = 192 * 1024
	archivePayload := make([]byte, archiveSize)
	for i := range archivePayload {
		archivePayload[i] = byte((i*19 + 5) % 251)
	}
	reportBytes := []byte("dropbox-namespace-folder-report")
	reportHash := dropboxContentHashHex(reportBytes)

	var (
		mu                    sync.Mutex
		listFolderPathRoots   []string
		filesDownloadRoots    []string
		sawRangeHeader        atomic.Bool
		getSharedLinkMetaHits = make(map[string]int)
		dropsRemaining        int
		dropAt                int
		shortStreamBytes      int
	)

	apiTLS := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if rng := r.Header.Get("Range"); rng != "" {
			sawRangeHeader.Store(true)
		}

		switch r.URL.Path {
		case "/2/sharing/list_folders":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"cursor": "f-cur-2",
				"entries": []map[string]any{
					{
						"access_type":           map[string]any{".tag": "viewer"},
						"is_inside_team_folder": false,
						"is_team_folder":        false,
						"owner_display_names":   []string{"Alice"},
						"name":                  "TeamDocs",
						"policy": map[string]any{
							"acl_update_policy":  map[string]any{".tag": "owner"},
							"shared_link_policy": map[string]any{".tag": "anyone"},
						},
						"preview_url":      "https://www.dropbox.com/scl/fo/sf-ro",
						"shared_folder_id": "sf-ro-1",
						"time_invited":     tInvited.Format("2006-01-02T15:04:05Z"),
					},
					{
						"access_type":           map[string]any{".tag": "editor"},
						"is_inside_team_folder": false,
						"is_team_folder":        false,
						"owner_display_names":   []string{"Bob"},
						"name":                  "Shared",
						"policy": map[string]any{
							"acl_update_policy":  map[string]any{".tag": "owner"},
							"shared_link_policy": map[string]any{".tag": "anyone"},
						},
						"preview_url":      "https://www.dropbox.com/scl/fo/sf-shared-a",
						"shared_folder_id": "1111aaaa-sf",
						"time_invited":     tInvited.Format("2006-01-02T15:04:05Z"),
					},
				},
			})
		case "/2/sharing/list_folders/continue":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"entries": []map[string]any{{
					"access_type":           map[string]any{".tag": "viewer_no_comment"},
					"is_inside_team_folder": false,
					"is_team_folder":        false,
					"owner_display_names":   []string{"UntouchedOwner"},
					"name":                  "UntouchedFolder",
					"policy": map[string]any{
						"acl_update_policy":  map[string]any{".tag": "owner"},
						"shared_link_policy": map[string]any{".tag": "anyone"},
					},
					"preview_url":      "https://www.dropbox.com/scl/fo/sf-untouched",
					"shared_folder_id": "sf-untouched",
					"time_invited":     tInvited.Format("2006-01-02T15:04:05Z"),
				}},
			})

		case "/2/sharing/list_received_files":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"cursor": "rf-cur-2",
				"entries": []map[string]any{
					{
						"access_type":         map[string]any{".tag": "viewer"},
						"id":                  "2222bbbb-file",
						"name":                "shared",
						"owner_display_names": []string{"Carol"},
						"policy": map[string]any{
							"acl_update_policy":  map[string]any{".tag": "owner"},
							"shared_link_policy": map[string]any{".tag": "anyone"},
						},
						"preview_url":  "https://www.dropbox.com/s/link-shared-file/shared?dl=0",
						"time_invited": tInvited.Format("2006-01-02T15:04:05Z"),
					},
					{
						"access_type":         map[string]any{".tag": "viewer"},
						"id":                  "id:archive-file",
						"name":                "archive.bin",
						"owner_display_names": []string{"Dave"},
						"policy": map[string]any{
							"acl_update_policy":  map[string]any{".tag": "owner"},
							"shared_link_policy": map[string]any{".tag": "anyone"},
						},
						"preview_url":  "https://www.dropbox.com/s/link-archive/archive.bin?dl=0",
						"time_invited": tInvited.Format("2006-01-02T15:04:05Z"),
					},
				},
			})
		case "/2/sharing/list_received_files/continue":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"entries": []map[string]any{
					{
						"access_type":         map[string]any{".tag": "viewer"},
						"id":                  "id:empty-file",
						"name":                "empty.txt",
						"owner_display_names": []string{"Eve"},
						"policy": map[string]any{
							"acl_update_policy":  map[string]any{".tag": "owner"},
							"shared_link_policy": map[string]any{".tag": "anyone"},
						},
						"preview_url":  "https://www.dropbox.com/s/link-empty/empty.txt?dl=0",
						"time_invited": tInvited.Format("2006-01-02T15:04:05Z"),
					},
					{
						"access_type":         map[string]any{".tag": "viewer"},
						"id":                  "id:no-meta-file",
						"name":                "nometa.txt",
						"owner_display_names": []string{"Frank"},
						"policy": map[string]any{
							"acl_update_policy":  map[string]any{".tag": "owner"},
							"shared_link_policy": map[string]any{".tag": "anyone"},
						},
						"preview_url":  "https://www.dropbox.com/s/link-nometa/nometa.txt?dl=0",
						"time_invited": tInvited.Format("2006-01-02T15:04:05Z"),
					},
				},
			})

		case "/2/sharing/get_shared_link_metadata":
			var arg struct {
				URL string `json:"url"`
			}
			_ = json.NewDecoder(r.Body).Decode(&arg)
			mu.Lock()
			getSharedLinkMetaHits[arg.URL]++
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			switch arg.URL {
			case "https://www.dropbox.com/s/link-archive/archive.bin?dl=0":
				_ = json.NewEncoder(w).Encode(map[string]any{
					".tag":            "file",
					"url":             arg.URL,
					"id":              "id:archive-file",
					"name":            "archive.bin",
					"link_permissions": map[string]any{"can_revoke": false},
					"client_modified": tInvited.Format("2006-01-02T15:04:05Z"),
					"server_modified": tModified.Format("2006-01-02T15:04:05Z"),
					"rev":             "rev-arch-1",
					"size":            archiveSize,
				})
			case "https://www.dropbox.com/s/link-nometa/nometa.txt?dl=0":
				w.WriteHeader(http.StatusConflict)
				_ = json.NewEncoder(w).Encode(map[string]any{
					"error_summary": "unsupported_link_type/..",
					"error":         map[string]any{".tag": "unsupported_link_type"},
				})
			case "https://www.dropbox.com/s/link-empty/empty.txt?dl=0":
				_ = json.NewEncoder(w).Encode(map[string]any{
					".tag":            "file",
					"url":             arg.URL,
					"id":              "id:empty-file",
					"name":            "empty.txt",
					"link_permissions": map[string]any{"can_revoke": false},
					"client_modified": tInvited.Format("2006-01-02T15:04:05Z"),
					"server_modified": tModified.Format("2006-01-02T15:04:05Z"),
					"rev":             "rev-empty-1",
					"size":            0,
				})
			default:
				_ = json.NewEncoder(w).Encode(map[string]any{
					".tag":            "file",
					"url":             arg.URL,
					"id":              "2222bbbb-file",
					"name":            "shared",
					"link_permissions": map[string]any{"can_revoke": false},
					"client_modified": tInvited.Format("2006-01-02T15:04:05Z"),
					"server_modified": tModified.Format("2006-01-02T15:04:05Z"),
					"rev":             "rev-shared-1",
					"size":            10,
				})
			}

		case "/2/sharing/get_shared_link_file":
			var arg struct {
				URL string `json:"url"`
			}
			_ = json.Unmarshal([]byte(r.Header.Get("Dropbox-API-Arg")), &arg)

			switch arg.URL {
			case "https://www.dropbox.com/s/link-empty/empty.txt?dl=0":
				metaJSON, _ := json.Marshal(map[string]any{
					".tag":            "file",
					"url":             arg.URL,
					"id":              "id:empty-file",
					"name":            "empty.txt",
					"link_permissions": map[string]any{"can_revoke": false},
					"client_modified": tInvited.Format("2006-01-02T15:04:05Z"),
					"server_modified": tModified.Format("2006-01-02T15:04:05Z"),
					"rev":             "rev-empty-1",
					"size":            0,
				})
				w.Header().Set("Dropbox-API-Result", string(metaJSON))
				w.WriteHeader(http.StatusOK)

			case "https://www.dropbox.com/s/link-archive/archive.bin?dl=0":
				metaJSON, _ := json.Marshal(map[string]any{
					".tag":            "file",
					"url":             arg.URL,
					"id":              "id:archive-file",
					"name":            "archive.bin",
					"link_permissions": map[string]any{"can_revoke": false},
					"client_modified": tInvited.Format("2006-01-02T15:04:05Z"),
					"server_modified": tModified.Format("2006-01-02T15:04:05Z"),
					"rev":             "rev-arch-1",
					"size":            archiveSize,
				})
				mu.Lock()
				shouldDrop := dropsRemaining > 0
				if shouldDrop {
					dropsRemaining--
				}
				dAt := dropAt
				shortLen := shortStreamBytes
				mu.Unlock()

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
					if cut > len(archivePayload) {
						cut = len(archivePayload) / 2
					}
					_, _ = fmt.Fprintf(buf, "HTTP/1.1 200 OK\r\nContent-Length: %d\r\nDropbox-API-Result: %s\r\n\r\n", len(archivePayload), string(metaJSON))
					_, _ = buf.Write(archivePayload[:cut])
					_ = buf.Flush()
					return
				}

				if shortLen > 0 && shortLen < len(archivePayload) {
					w.Header().Set("Dropbox-API-Result", string(metaJSON))
					w.Header().Set("Content-Length", fmt.Sprintf("%d", shortLen))
					w.WriteHeader(http.StatusOK)
					_, _ = w.Write(archivePayload[:shortLen])
					return
				}

				w.Header().Set("Dropbox-API-Result", string(metaJSON))
				w.Header().Set("Content-Length", fmt.Sprintf("%d", len(archivePayload)))
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write(archivePayload)

			default:
				http.NotFound(w, r)
			}

		// rclone dropbox child store endpoints (root_namespace via Dropbox-API-Path-Root header).
		case "/2/files/list_folder":
			pathRoot := r.Header.Get("Dropbox-API-Path-Root")
			mu.Lock()
			listFolderPathRoots = append(listFolderPathRoots, pathRoot)
			mu.Unlock()
			if strings.Contains(pathRoot, "sf-untouched") {
				t.Errorf("unselected UntouchedFolder must never be scanned (Path-Root=%q)", pathRoot)
				http.Error(w, "unexpected scan", http.StatusInternalServerError)
				return
			}
			var arg struct {
				Path string `json:"path"`
			}
			_ = json.NewDecoder(r.Body).Decode(&arg)
			normArgPath := strings.Trim(arg.Path, "/")
			w.Header().Set("Content-Type", "application/json")
			if strings.Contains(pathRoot, "1111aaaa-sf") {
				switch normArgPath {
				case "":
					_ = json.NewEncoder(w).Encode(map[string]any{
						"has_more": false,
						"cursor":   "c-shared",
						"entries": []map[string]any{{
							".tag":         "folder",
							"id":           "id:sub-shared",
							"name":         "sub",
							"path_lower":   "/sub",
							"path_display": "/sub",
						}},
					})
				case "sub":
					_ = json.NewEncoder(w).Encode(map[string]any{
						"has_more": false,
						"cursor":   "c-shared-sub",
						"entries": []map[string]any{{
							".tag":            "file",
							"id":              "id:leaf-a",
							"name":            "a.txt",
							"path_lower":      "/sub/a.txt",
							"path_display":    "/sub/a.txt",
							"client_modified": tModified.Format("2006-01-02T15:04:05Z"),
							"server_modified": tModified.Format("2006-01-02T15:04:05Z"),
							"rev":             "rev-a",
							"size":            5,
							"is_downloadable": true,
							"content_hash":    dropboxContentHashHex([]byte("hello")),
						}},
					})
				default:
					_ = json.NewEncoder(w).Encode(map[string]any{"has_more": false, "entries": []any{}})
				}
				return
			}
			// sf-ro-1 (TeamDocs)
			switch normArgPath {
			case "":
				_ = json.NewEncoder(w).Encode(map[string]any{
					"has_more": false,
					"cursor":   "c-ro",
					"entries": []map[string]any{{
						".tag":         "folder",
						"id":           "id:sub-ro",
						"name":         "sub",
						"path_lower":   "/sub",
						"path_display": "/sub",
					}},
				})
			case "sub":
				_ = json.NewEncoder(w).Encode(map[string]any{
					"has_more": false,
					"cursor":   "c-ro-sub",
					"entries": []map[string]any{{
						".tag":            "file",
						"id":              "id:report-ro",
						"name":            "report.txt",
						"path_lower":      "/sub/report.txt",
						"path_display":    "/sub/report.txt",
						"client_modified": tModified.Format("2006-01-02T15:04:05Z"),
						"server_modified": tModified.Format("2006-01-02T15:04:05Z"),
						"rev":             "rev-report",
						"size":            len(reportBytes),
						"is_downloadable": true,
						"content_hash":    reportHash,
					}},
				})
			default:
				_ = json.NewEncoder(w).Encode(map[string]any{"has_more": false, "entries": []any{}})
			}

		case "/2/files/get_metadata":
			pathRoot := r.Header.Get("Dropbox-API-Path-Root")
			var arg struct {
				Path string `json:"path"`
			}
			_ = json.NewDecoder(r.Body).Decode(&arg)
			normArgPath := strings.Trim(arg.Path, "/")
			w.Header().Set("Content-Type", "application/json")
			switch {
			case strings.Contains(pathRoot, "sf-ro-1") && strings.EqualFold(normArgPath, "sub/report.txt"):
				_ = json.NewEncoder(w).Encode(map[string]any{
					".tag":            "file",
					"id":              "id:report-ro",
					"name":            "report.txt",
					"path_lower":      "/sub/report.txt",
					"path_display":    "/sub/report.txt",
					"client_modified": tModified.Format("2006-01-02T15:04:05Z"),
					"server_modified": tModified.Format("2006-01-02T15:04:05Z"),
					"rev":             "rev-report",
					"size":            len(reportBytes),
					"is_downloadable": true,
					"content_hash":    reportHash,
				})
			case strings.Contains(pathRoot, "1111aaaa-sf") && strings.EqualFold(normArgPath, "sub"):
				_ = json.NewEncoder(w).Encode(map[string]any{
					".tag":         "folder",
					"id":           "id:sub-shared",
					"name":         "sub",
					"path_lower":   "/sub",
					"path_display": "/sub",
				})
			case strings.Contains(pathRoot, "1111aaaa-sf") && strings.EqualFold(normArgPath, "sub/a.txt"):
				_ = json.NewEncoder(w).Encode(map[string]any{
					".tag":            "file",
					"id":              "id:leaf-a",
					"name":            "a.txt",
					"path_lower":      "/sub/a.txt",
					"path_display":    "/sub/a.txt",
					"client_modified": tModified.Format("2006-01-02T15:04:05Z"),
					"server_modified": tModified.Format("2006-01-02T15:04:05Z"),
					"rev":             "rev-a",
					"size":            5,
					"is_downloadable": true,
					"content_hash":    dropboxContentHashHex([]byte("hello")),
				})
			default:
				w.WriteHeader(http.StatusConflict)
				_ = json.NewEncoder(w).Encode(map[string]any{
					"error_summary": "path/not_found/..",
					"error": map[string]any{
						".tag": "path",
						"path": map[string]any{".tag": "not_found"},
					},
				})
			}

		case "/2/files/download":
			pathRoot := r.Header.Get("Dropbox-API-Path-Root")
			mu.Lock()
			filesDownloadRoots = append(filesDownloadRoots, pathRoot)
			mu.Unlock()
			metaJSON, _ := json.Marshal(map[string]any{
				"id":              "id:report-ro",
				"name":            "report.txt",
				"path_lower":      "/sub/report.txt",
				"path_display":    "/sub/report.txt",
				"client_modified": tModified.Format("2006-01-02T15:04:05Z"),
				"server_modified": tModified.Format("2006-01-02T15:04:05Z"),
				"rev":             "rev-report",
				"size":            len(reportBytes),
				"is_downloadable": true,
				"content_hash":    reportHash,
			})
			w.Header().Set("Dropbox-API-Result", string(metaJSON))
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(reportBytes)))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(reportBytes)

		default:
			http.NotFound(w, r)
		}
	}))
	defer apiTLS.Close()

	proxyAddr := startTLSRedirectConnectProxy(t, apiTLS.Listener.Addr().String())
	acct := state.Account{ID: "acct-dbx-swm", Provider: "dropbox", CredentialKey: "cred-dbx-swm"}
	if err := vault.Set(acct.CredentialKey, credentials.Credentials{
		TokenJSON:    testTokenJSON("dbx-swm-tok", time.Now().Add(time.Hour)),
		ProxyMode:    ProxyModeHTTP,
		ProxyAddress: proxyAddr,
	}); err != nil {
		t.Fatalf("vault.Set: %v", err)
	}

	// Verify BuildConfigValues never enables shared_files.
	cfgCheck, err := BuildConfigValues("dropbox", credentials.Credentials{TokenJSON: "{}"}, "sf-ro-1", "dropbox_namespace", "")
	if err != nil {
		t.Fatalf("BuildConfigValues: %v", err)
	}
	if cfgCheck["shared_files"] != "" || cfgCheck["root_namespace"] != "sf-ro-1" {
		t.Fatalf("unexpected dropbox config values: %+v", cfgCheck)
	}

	mgr, err := NewManager(ManagerOptions{Credentials: vault})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	mgr.dropboxURLGenerator = func(hostType, namespace, route string) string {
		return fmt.Sprintf("%s/2/%s/%s", apiTLS.URL, namespace, route)
	}
	mgr.dropboxHTTPClient = apiTLS.Client()

	st, err := mgr.StoreFor(baseCtx, acct, state.Mapping{
		ID:              "map-dbx-swm",
		AccountID:       acct.ID,
		RemoteDriveType: "shared_with_me",
	})
	if err != nil {
		t.Fatalf("StoreFor(shared_with_me): %v", err)
	}

	caps := st.Capabilities()
	if caps.SupportsChangeNotify || caps.CaseSensitive {
		t.Fatalf("unexpected dropbox shared capabilities: %+v", caps)
	}
	if _, err := st.WatchChanges(baseCtx); err == nil {
		t.Fatalf("expected WatchChanges error on dropboxSharedStore")
	}

	// 1. Top-level merge + disambiguation + metadata.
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
		"Shared [1111aaaa]",
		"TeamDocs",
		"UntouchedFolder",
		"archive.bin",
		"empty.txt",
		"nometa.txt",
		"shared [2222bbbb]",
	}
	if !slices.Equal(gotPaths, wantPaths) {
		t.Fatalf("top-level paths =\n%v\nwant:\n%v", gotPaths, wantPaths)
	}
	sharedDir := byPath["Shared [1111aaaa]"]
	if !sharedDir.IsDir || sharedDir.ReadOnly || sharedDir.Owner != "Bob" ||
		sharedDir.DriveID != "1111aaaa-sf" || sharedDir.DriveType != "dropbox_namespace" || sharedDir.RootID != "" {
		t.Fatalf("unexpected Shared [1111aaaa] entry: %+v", sharedDir)
	}
	teamDocs := byPath["TeamDocs"]
	if !teamDocs.IsDir || !teamDocs.ReadOnly || teamDocs.Owner != "Alice" ||
		teamDocs.DriveID != "sf-ro-1" || teamDocs.DriveType != "dropbox_namespace" || teamDocs.RootID != "" {
		t.Fatalf("unexpected TeamDocs entry: %+v", teamDocs)
	}
	sharedFile := byPath["shared [2222bbbb]"]
	if sharedFile.IsDir || sharedFile.DriveID != "" || sharedFile.DriveType != "" || sharedFile.RootID != "" || sharedFile.Size != -1 {
		t.Fatalf("unexpected standalone received file top entry: %+v", sharedFile)
	}

	// 2. Folder subtree delegation to cached rclone dropbox *Store (root_namespace).
	subEntries, err := st.(backend.DirLister).ListDir(baseCtx, "TeamDocs")
	if err != nil {
		t.Fatalf("ListDir(TeamDocs): %v", err)
	}
	if len(subEntries) != 1 || subEntries[0].RelPath != "TeamDocs/sub" {
		t.Fatalf("unexpected TeamDocs ListDir: %+v", subEntries)
	}
	dbxStore := st.(*dropboxSharedStore)
	dbxStore.mu.Lock()
	child1 := dbxStore.childStores["sf-ro-1"]
	dbxStore.mu.Unlock()
	if child1 == nil || !strings.HasPrefix(child1.rfs.String(), "Dropbox") {
		t.Fatalf("expected cached rclone dropbox *Store, got %+v", child1)
	}

	allTeamDocs, err := st.List(baseCtx, "TeamDocs")
	if err != nil {
		t.Fatalf("List(TeamDocs): %v", err)
	}
	var roPaths []string
	for _, e := range allTeamDocs {
		roPaths = append(roPaths, e.RelPath)
	}
	if !slices.Equal(roPaths, []string{"TeamDocs/sub", "TeamDocs/sub/report.txt"}) {
		t.Fatalf("List(TeamDocs) paths = %v", roPaths)
	}
	dbxStore.mu.Lock()
	child2 := dbxStore.childStores["sf-ro-1"]
	dbxStore.mu.Unlock()
	if child1 != child2 {
		t.Fatalf("expected cached child dropbox *Store reuse")
	}

	var dlChild bytes.Buffer
	dlChildEntry, err := st.Download(baseCtx, "TeamDocs/sub/report.txt", &dlChild, nil)
	if err != nil {
		t.Fatalf("Download(TeamDocs/sub/report.txt): %v", err)
	}
	if !bytes.Equal(dlChild.Bytes(), reportBytes) || dlChildEntry.RelPath != "TeamDocs/sub/report.txt" || !dlChildEntry.ReadOnly {
		t.Fatalf("unexpected child download: len=%d entry=%+v", dlChild.Len(), dlChildEntry)
	}
	mu.Lock()
	rootsSnapshot := slices.Clone(listFolderPathRoots)
	dlRootsSnapshot := slices.Clone(filesDownloadRoots)
	mu.Unlock()
	if len(rootsSnapshot) == 0 || !strings.Contains(rootsSnapshot[0], "sf-ro-1") {
		t.Fatalf("expected Dropbox-API-Path-Root with sf-ro-1 on list_folder, got %v", rootsSnapshot)
	}
	if len(dlRootsSnapshot) == 0 || !strings.Contains(dlRootsSnapshot[0], "sf-ro-1") {
		t.Fatalf("expected Dropbox-API-Path-Root with sf-ro-1 on files/download, got %v", dlRootsSnapshot)
	}

	// 3. Standalone file Stat (with metadata + Size:-1 fallback) and clean byte-0 retry Download.
	archStat, err := st.Stat(baseCtx, "archive.bin")
	if err != nil {
		t.Fatalf("Stat(archive.bin): %v", err)
	}
	if archStat.Size != archiveSize || !archStat.ModTime.Equal(tModified) || archStat.ETag != "rev:rev-arch-1" {
		t.Fatalf("unexpected archive.bin Stat: %+v", archStat)
	}
	noMetaStat, err := st.Stat(baseCtx, "nometa.txt")
	if err != nil {
		t.Fatalf("Stat(nometa.txt) fallback error: %v", err)
	}
	if noMetaStat.Size != -1 {
		t.Fatalf("expected Size == -1 fallback when metadata unavailable, got %+v", noMetaStat)
	}

	t.Run("standalone download retries cleanly from byte 0 with zero Range headers", func(t *testing.T) {
		sawRangeHeader.Store(false)
		mu.Lock()
		dropsRemaining = 2
		dropAt = 48 * 1024
		shortStreamBytes = 0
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
		if sawRangeHeader.Load() {
			t.Fatalf("expected ZERO Range headers on Dropbox shared-link download")
		}
		if !bytes.Equal(buf.Bytes(), archivePayload) {
			t.Fatalf("recovered payload mismatch (got %d bytes, want %d)", buf.Len(), archiveSize)
		}
		if lastWritten != archiveSize || got.Size != archiveSize || !got.ModTime.Equal(tModified) || got.ETag != "rev:rev-arch-1" {
			t.Fatalf("unexpected standalone download result: lastWritten=%d got=%+v", lastWritten, got)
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

	t.Run("aborts with ErrTransient after >3 drops or short byte count", func(t *testing.T) {
		mu.Lock()
		dropsRemaining = 4
		dropAt = 32 * 1024
		shortStreamBytes = 0
		mu.Unlock()
		var buf bytes.Buffer
		if _, err := st.Download(baseCtx, "archive.bin", &buf, nil); !errors.Is(err, backend.ErrTransient) {
			t.Fatalf("expected ErrTransient after >3 drops, got %v", err)
		}

		mu.Lock()
		dropsRemaining = 0
		shortStreamBytes = 1024
		mu.Unlock()
		buf.Reset()
		if _, err := st.Download(baseCtx, "archive.bin", &buf, nil); !errors.Is(err, backend.ErrTransient) {
			t.Fatalf("expected ErrTransient on short stream vs FileLinkMetadata.Size, got %v", err)
		}
	})

	// 4. ListTargets: empty = 0 calls; targeted paths only; UntouchedFolder never touched.
	tl := st.(backend.TargetedLister)
	mu.Lock()
	getSharedLinkMetaHits = make(map[string]int)
	mu.Unlock()
	emptyGot, err := tl.ListTargets(baseCtx, "", nil)
	if err != nil {
		t.Fatalf("ListTargets(nil): %v", err)
	}
	if len(emptyGot) != 0 {
		t.Fatalf("expected empty ListTargets result, got %+v", emptyGot)
	}

	targetsGot, err := tl.ListTargets(baseCtx, "", []string{
		"Shared [1111aaaa]/sub/a.txt",
		"shared [1111aaaa]/sub",
		"archive.bin",
		"missing.txt",
	})
	if err != nil {
		t.Fatalf("ListTargets: %v", err)
	}
	var targetPaths []string
	for _, e := range targetsGot {
		targetPaths = append(targetPaths, e.RelPath)
	}
	wantTargets := []string{
		"Shared [1111aaaa]",
		"Shared [1111aaaa]/sub",
		"Shared [1111aaaa]/sub/a.txt",
		"archive.bin",
	}
	if !slices.Equal(targetPaths, wantTargets) {
		t.Fatalf("ListTargets paths = %v, want %v", targetPaths, wantTargets)
	}
	for _, e := range targetsGot {
		if e.RelPath == "archive.bin" && e.Size != archiveSize {
			t.Fatalf("expected ListTargets standalone file enriched with Size=%d, got %+v", archiveSize, e)
		}
	}

	// 5. Write permissions on virtual root and read-only shared folders.
	if _, err := st.Mkdir(baseCtx, ""); !errors.Is(err, backend.ErrPermissionDenied) {
		t.Fatalf("Mkdir(\"\") = %v, want ErrPermissionDenied", err)
	}
	if _, err := st.Mkdir(baseCtx, "NewTop"); !errors.Is(err, backend.ErrPermissionDenied) {
		t.Fatalf("Mkdir(NewTop) = %v, want ErrPermissionDenied", err)
	}
	if _, err := st.Upload(baseCtx, "top.txt", strings.NewReader("x"), 1, tModified, nil); !errors.Is(err, backend.ErrPermissionDenied) {
		t.Fatalf("Upload(top.txt) = %v, want ErrPermissionDenied", err)
	}
	if _, err := st.Upload(baseCtx, "TeamDocs/sub/x.txt", strings.NewReader("x"), 1, tModified, nil); !errors.Is(err, backend.ErrPermissionDenied) {
		t.Fatalf("Upload into read-only folder = %v, want ErrPermissionDenied", err)
	}
	if err := st.Delete(baseCtx, "TeamDocs"); !errors.Is(err, backend.ErrPermissionDenied) {
		t.Fatalf("Delete(TeamDocs) = %v, want ErrPermissionDenied", err)
	}
	if _, err := st.Move(baseCtx, "TeamDocs/sub/report.txt", "Shared [1111aaaa]/report.txt"); !errors.Is(err, backend.ErrPermissionDenied) {
		t.Fatalf("Move across shared roots = %v, want ErrPermissionDenied", err)
	}

	// 6. OAuth token refresh + ProxyModeDirect isolation.
	t.Run("oauth refresh persists across discovery and shared store under ProxyModeDirect", func(t *testing.T) {
		t.Setenv("HTTP_PROXY", "http://127.0.0.1:1")
		t.Setenv("HTTPS_PROXY", "http://127.0.0.1:1")
		t.Setenv("ALL_PROXY", "socks5://127.0.0.1:1")

		const (
			oldTok = "dbx-expired-0"
			tok1   = "dbx-refreshed-1"
			ref1   = "dbx-rot-ref-1"
			tok2   = "dbx-refreshed-2"
			ref2   = "dbx-rot-ref-2"
			cid    = "byo-dbx-cid"
			csec   = "byo-dbx-csec"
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

		directSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			switch r.URL.Path {
			case "/2/users/get_current_account":
				if r.Header.Get("Authorization") != "Bearer "+tok1 {
					w.WriteHeader(http.StatusUnauthorized)
					_, _ = w.Write([]byte(`{"error_summary":"expired_access_token/","error":{".tag":"expired_access_token"}}`))
					return
				}
				_ = json.NewEncoder(w).Encode(map[string]any{
					"account_id":     "dbid:dir",
					"name":           map[string]any{"display_name": "Direct User"},
					"email":          "dir@example.com",
					"email_verified": true,
					"disabled":       false,
					"locale":         "en",
					"referral_link":  "https://db.tt/dir",
					"is_paired":      false,
					"account_type":   map[string]any{".tag": "basic"},
					"root_info":      map[string]any{".tag": "user", "root_namespace_id": "ns-1", "home_namespace_id": "ns-1"},
				})
			case "/2/sharing/list_folders":
				if r.Header.Get("Authorization") != "Bearer "+tok1 && r.Header.Get("Authorization") != "Bearer "+tok2 {
					w.WriteHeader(http.StatusUnauthorized)
					_, _ = w.Write([]byte(`{"error_summary":"expired_access_token/","error":{".tag":"expired_access_token"}}`))
					return
				}
				_ = json.NewEncoder(w).Encode(map[string]any{"entries": []any{}})
			case "/2/sharing/list_received_files":
				if r.Header.Get("Authorization") != "Bearer "+tok2 {
					w.WriteHeader(http.StatusUnauthorized)
					_, _ = w.Write([]byte(`{"error_summary":"expired_access_token/","error":{".tag":"expired_access_token"}}`))
					return
				}
				_ = json.NewEncoder(w).Encode(map[string]any{
					"entries": []map[string]any{{
						"access_type": map[string]any{".tag": "viewer"},
						"id":          "id:dir-1",
						"name":        "ok.txt",
						"policy": map[string]any{
							"acl_update_policy":  map[string]any{".tag": "owner"},
							"shared_link_policy": map[string]any{".tag": "anyone"},
						},
						"preview_url":  "https://www.dropbox.com/s/dir/ok.txt?dl=0",
						"time_invited": tInvited.Format("2006-01-02T15:04:05Z"),
					}},
				})
			default:
				http.NotFound(w, r)
			}
		}))
		defer directSrv.Close()

		dirAcct := state.Account{ID: "acct-dbx-dir", Provider: "dropbox", CredentialKey: "cred-dbx-dir"}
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
		dirMgr.dropboxURLGenerator = func(hostType, namespace, route string) string {
			return fmt.Sprintf("%s/2/%s/%s", directSrv.URL, namespace, route)
		}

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
			ID:              "map-dbx-direct",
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
			t.Fatalf("unexpected direct shared entries: %+v", gotDirEntries)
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
