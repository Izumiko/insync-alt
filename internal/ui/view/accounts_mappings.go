package view

import (
	"context"
	"fmt"
	"path"
	"slices"
	"strconv"
	"strings"
	"time"

	s "github.com/egoist/mygo/style"
	"github.com/egoist/mygo/ui"

	"insync-alt/internal/ui/ipcclient"
	"insync-alt/pkg/ipc"
)

var (
	oauthProviders      = []string{"onedrive", "gdrive", "dropbox", "webdav"}
	webdavVendors       = []string{"other", "nextcloud", "owncloud", "sharepoint"}
	webdavReauthVendors = []string{"", "other", "nextcloud", "owncloud", "sharepoint"}
	mappingModes    = []string{"two_way", "backup"}
	conflictPolicies = []string{"inherit", "queue", "auto_rename"}

	dialogPanelStyle = s.Of(
		s.Width(500),
		s.MaxWidth(540),
		s.Gap(10),
	)

	fieldLabelStyle = s.Of(
		s.FontSize(12),
		s.FontWeight(s.Medium),
		s.TextColor(s.Palette.TextMuted),
	)

	fieldGroupStyle = s.Of(
		s.Gap(4),
	)

	badgePillStyle = s.Of(
		s.Padding(2, 7),
		s.Radius(999),
		s.Background(s.Palette.SurfacePressed),
		s.BorderWidth(1),
		s.BorderColor(s.Palette.Border),
		s.FontSize(11),
		s.FontWeight(s.Medium),
		s.TextColor(s.Palette.Text),
		s.NoShrink(true),
	)

	backupBadgeStyle = s.Of(
		s.Padding(2, 7),
		s.Radius(999),
		s.Background(s.Palette.Warning.Alpha(0.18)),
		s.BorderWidth(1),
		s.BorderColor(s.Palette.Warning.Alpha(0.5)),
		s.FontSize(11),
		s.FontWeight(s.Medium),
		s.TextColor(s.Palette.Text),
		s.NoShrink(true),
	)

	dirtyBadgeStyle = s.Of(
		s.Padding(2, 7),
		s.Radius(999),
		s.Background(s.Palette.Accent.Alpha(0.16)),
		s.BorderWidth(1),
		s.BorderColor(s.Palette.Accent.Alpha(0.45)),
		s.FontSize(11),
		s.FontWeight(s.Medium),
		s.TextColor(s.Palette.Text),
		s.NoShrink(true),
	)

	subPanelStyle = s.Of(
		s.Background(s.Palette.Background),
		s.BorderWidth(1),
		s.BorderColor(s.Palette.Border),
		s.Radius(6),
		s.Padding(8),
		s.Gap(6),
	)

	codeBoxStyle = s.Of(
		s.FontSize(11),
		s.TextColor(s.Palette.Text),
		s.Background(s.Palette.Background),
		s.BorderWidth(1),
		s.BorderColor(s.Palette.Border),
		s.Radius(4),
		s.Padding(6, 8),
	)
)

type accountModalReq struct {
	reauth  bool
	account ipc.AccountInfo
}

type mappingModalReq struct {
	edit    bool
	mapping ipc.MappingInfo
}

func normalizeUIProvider(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "drive", "google_drive", "gdrive":
		return "gdrive"
	case "onedrive":
		return "onedrive"
	case "dropbox":
		return "dropbox"
	case "webdav":
		return "webdav"
	default:
		if raw = strings.TrimSpace(raw); raw != "" {
			return raw
		}
		return "onedrive"
	}
}

func findAccount(snap ipcclient.Snapshot, id string) (ipc.AccountInfo, bool) {
	for _, a := range snap.Accounts {
		if a.ID == id {
			return a, true
		}
	}
	return ipc.AccountInfo{}, false
}

func accountDisplayName(snap ipcclient.Snapshot, id string) string {
	if a, ok := findAccount(snap, id); ok {
		if name := strings.TrimSpace(a.DisplayName); name != "" {
			return name
		}
		if p := strings.TrimSpace(a.Provider); p != "" {
			return p
		}
	}
	if id == "" {
		return "Unknown Account"
	}
	return id
}

func findMapping(snap ipcclient.Snapshot, id string) (ipc.MappingInfo, bool) {
	for _, m := range snap.Mappings {
		if m.ID == id {
			return m, true
		}
	}
	return ipc.MappingInfo{}, false
}

func mappingLabel(snap ipcclient.Snapshot, m ipc.MappingInfo) string {
	acct := accountDisplayName(snap, m.AccountID)
	rem := m.RemoteRoot
	if rem == "" {
		rem = "/"
	}
	return fmt.Sprintf("%s (%s → %s)", acct, m.LocalRoot, rem)
}

func isBackupMapping(snap ipcclient.Snapshot, mappingID string) bool {
	m, ok := findMapping(snap, mappingID)
	return ok && strings.EqualFold(strings.TrimSpace(m.Mode), "backup")
}

func renderAccountsMappingsTab(vs *viewState) {
	accountModal := ui.NewSignal[*accountModalReq](nil)
	mappingModal := ui.NewSignal[*mappingModalReq](nil)

	confirmRemoveAccOpen := ui.NewSignal(false)
	confirmRemoveAcc := ui.NewSignal(ipc.AccountInfo{})

	confirmDeleteMapOpen := ui.NewSignal(false)
	confirmDeleteMap := ui.NewSignal(ipc.MappingInfo{})

	ui.ScrollView().Style(scrollAreaStyle).Children(func() {
		ui.Column().Style(scrollContentStyle).Children(func() {
			// Accounts section.
			ui.Column().Style(cardStyle).Children(func() {
				ui.Row().Style(rowCenterStyle).Children(func() {
					ui.Text("Accounts").Style(sectionTitleStyle)
					ui.Spacer()
					ui.PrimaryButton("Add Account").Disabled(func() bool {
						return vs.client == nil || !vs.snapshot.Get().Connected || vs.busy.Get()
					}).OnClick(func() {
						accountModal.Set(&accountModalReq{})
					})
				})

				ui.Show(func() bool {
					return len(vs.snapshot.Get().Accounts) > 0
				}, func() {
					ui.Column().Style(sectionStyle).Children(func() {
						ui.For(func() []ipc.AccountInfo {
							return vs.snapshot.Get().Accounts
						}, func(a ipc.AccountInfo) string {
							return a.ID
						}, func(a ipc.AccountInfo) {
							renderAccountRow(vs, a, func() {
								accountModal.Set(&accountModalReq{reauth: true, account: a})
							}, func() {
								confirmRemoveAcc.Set(a)
								confirmRemoveAccOpen.Set(true)
							})
						})
					})
				}, func() {
					ui.Text("No accounts connected").Style(mutedStyle)
				})
			})

			// Mappings section.
			ui.Column().Style(cardStyle).Children(func() {
				ui.Row().Style(rowCenterStyle).Children(func() {
					ui.Text("Mappings").Style(sectionTitleStyle)
					ui.Spacer()
					ui.PrimaryButton("New Mapping").Disabled(func() bool {
						snap := vs.snapshot.Get()
						return vs.client == nil || !snap.Connected || len(snap.Accounts) == 0 || vs.busy.Get()
					}).OnClick(func() {
						mappingModal.Set(&mappingModalReq{})
					})
				})

				ui.Show(func() bool {
					return len(vs.snapshot.Get().Mappings) > 0
				}, func() {
					ui.Column().Style(sectionStyle).Children(func() {
						ui.For(func() []ipc.MappingInfo {
							return vs.snapshot.Get().Mappings
						}, func(m ipc.MappingInfo) string {
							return m.ID
						}, func(m ipc.MappingInfo) {
							renderMappingRow(vs, m, func() {
								mappingModal.Set(&mappingModalReq{edit: true, mapping: m})
							}, func() {
								confirmDeleteMap.Set(m)
								confirmDeleteMapOpen.Set(true)
							})
						})
					})
				}, func() {
					ui.Text("No folder mappings configured").Style(mutedStyle)
				})
			})
		})
	})

	renderAccountDialog(vs, accountModal)
	renderMappingDialog(vs, mappingModal)

	ui.AlertDialog(confirmRemoveAccOpen,
		"Remove Account?",
		func() string {
			a := confirmRemoveAcc.Get()
			name := strings.TrimSpace(a.DisplayName)
			if name == "" {
				name = a.ID
			}
			return fmt.Sprintf("Remove %q? Any mappings using this account will be affected.", name)
		},
		ui.AlertButton{Label: "Cancel"},
		ui.AlertButton{
			Label:       "Remove",
			Destructive: true,
			OnClick: func() {
				if vs.client == nil {
					return
				}
				accID := confirmRemoveAcc.Peek().ID
				vs.runAsync(ui.Current(), func(ctx context.Context) error {
					return vs.client.RemoveAccount(ctx, accID)
				}, func() {
					vs.setInfo("Account removed.")
				})
			},
		},
	)

	ui.AlertDialog(confirmDeleteMapOpen,
		"Delete Mapping?",
		func() string {
			m := confirmDeleteMap.Get()
			return fmt.Sprintf("Delete mapping %q → %q? Local and remote files will not be deleted.", m.LocalRoot, m.RemoteRoot)
		},
		ui.AlertButton{Label: "Cancel"},
		ui.AlertButton{
			Label:       "Delete",
			Destructive: true,
			OnClick: func() {
				if vs.client == nil {
					return
				}
				mapID := confirmDeleteMap.Peek().ID
				vs.runAsync(ui.Current(), func(ctx context.Context) error {
					return vs.client.DeleteMapping(ctx, mapID)
				}, func() {
					vs.setInfo("Mapping deleted.")
				})
			},
		},
	)
}

func renderAccountRow(vs *viewState, a ipc.AccountInfo, onReauth, onRemove func()) {
	status := strings.TrimSpace(a.Status)
	if status == "" {
		status = "active"
	}
	dotState := "idle"
	if status != "active" {
		dotState = "degraded"
	}
	name := strings.TrimSpace(a.DisplayName)
	if name == "" {
		name = a.Provider
	}

	ui.Row().Style(listItemStyle, s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(8), s.Wrap(true)).Children(func() {
		ui.Column().Style(statusDotBaseStyle, s.Background(statusColor(dotState)))
		ui.Text(a.Provider).Style(badgePillStyle)
		ui.Column().Style(s.Grow(1), s.MinWidth(120), s.Gap(1)).Children(func() {
			ui.Text(name).Style(bodyStrongStyle)
			ui.Text(status).Style(smallMutedStyle)
		})
		ui.Button("Reauth").Disabled(func() bool {
			return vs.client == nil || !vs.snapshot.Get().Connected || vs.busy.Get()
		}).OnClick(onReauth)
		ui.Button("Remove").Disabled(func() bool {
			return vs.client == nil || !vs.snapshot.Get().Connected || vs.busy.Get()
		}).OnClick(onRemove)
	})
}

func renderMappingRow(vs *viewState, m ipc.MappingInfo, onEdit, onDelete func()) {
	status := strings.TrimSpace(m.Status)
	if m.Paused {
		status = "paused"
	}
	if status == "" {
		status = "idle"
	}
	mode := strings.TrimSpace(m.Mode)
	if mode == "" {
		mode = "two_way"
	}
	policy := strings.TrimSpace(m.ConflictPolicy)
	if policy == "" {
		policy = "inherit"
	}
	remote := m.RemoteRoot
	if remote == "" {
		remote = "/"
	}

	ui.Column().Style(listItemStyle).Children(func() {
		ui.Row().Style(rowCenterStyle, s.Wrap(true)).Children(func() {
			ui.Column().Style(statusDotBaseStyle, s.Background(statusColor(status)))
			ui.Text(fmt.Sprintf("%s → %s", m.LocalRoot, remote)).Style(ellipsisTextStyle)
			ui.Text(mode).Style(func() s.Attr {
				if mode == "backup" {
					return backupBadgeStyle
				}
				return badgePillStyle
			}())
			if mode == "backup" && m.BackupDeleteRemote {
				ui.Text("backup_delete_remote").Style(backupBadgeStyle)
			}
			ui.Text(policy).Style(badgePillStyle)
			ui.Text(status).Style(smallMutedStyle)
		})

		ui.Row().Style(rowCenterStyle, s.Wrap(true)).Children(func() {
			ui.Text(func() string {
				return accountDisplayName(vs.snapshot.Get(), m.AccountID)
			}).Style(smallMutedStyle)
			if m.PollIntervalSec > 0 {
				ui.Text(fmt.Sprintf("· poll %ds", m.PollIntervalSec)).Style(smallMutedStyle)
			}
			ui.Spacer()
			pauseLabel := "Pause"
			if m.Paused {
				pauseLabel = "Resume"
			}
			ui.Button(pauseLabel).Label(pauseLabel + " " + m.LocalRoot).Disabled(func() bool {
				return vs.client == nil || !vs.snapshot.Get().Connected || vs.busy.Get()
			}).OnClick(func() {
				if vs.client == nil {
					return
				}
				c := ui.Current()
				if m.Paused {
					vs.runAsync(c, func(ctx context.Context) error {
						_, err := vs.client.ResumeMapping(ctx, m.ID)
						return err
					}, nil)
					return
				}
				vs.runAsync(c, func(ctx context.Context) error {
					_, err := vs.client.PauseMapping(ctx, m.ID)
					return err
				}, nil)
			})
			ui.Button("Scan").Label("Scan " + m.LocalRoot).Disabled(func() bool {
				return vs.client == nil || !vs.snapshot.Get().Connected || vs.busy.Get()
			}).OnClick(func() {
				if vs.client == nil {
					return
				}
				vs.runAsync(ui.Current(), func(ctx context.Context) error {
					return vs.client.TriggerScan(ctx, m.ID)
				}, func() {
					vs.setInfo("Scan requested.")
				})
			})
			ui.Button("Edit").Label("Edit " + m.LocalRoot).Disabled(func() bool {
				return vs.client == nil || !vs.snapshot.Get().Connected || vs.busy.Get()
			}).OnClick(onEdit)
			ui.Button("Delete").Label("Delete " + m.LocalRoot).Disabled(func() bool {
				return vs.client == nil || !vs.snapshot.Get().Connected || vs.busy.Get()
			}).OnClick(onDelete)
		})

		if m.LastError != "" {
			ui.Text(m.LastError).Style(errorTextStyle)
		}
	})
}

func renderAccountDialog(vs *viewState, modal *ui.Signal[*accountModalReq]) {
	ui.DialogFor(modal, func(req *accountModalReq, panel ui.Element) {
		title := "Add Account"
		initProvider := "onedrive"
		initName := ""
		if req.reauth {
			title = "Reauth Account"
			initProvider = normalizeUIProvider(req.account.Provider)
			initName = req.account.DisplayName
		}

		panel.Label(title).Style(dialogPanelStyle)

		provider := ui.NewSignal(initProvider)
		displayName := ui.NewSignal(initName)

		// OAuth2 fields (secret signals explicitly cleared on submit, cancel, and close).
		clientID := ui.NewSignal("")
		clientSecret := ui.NewSignal("").OwnedWrite()
		headless := ui.NewSignal(false)
		oauthSession := ui.NewSignal[*ipc.StartOAuthResult](nil)
		codeOrURL := ui.NewSignal("").OwnedWrite()

		// WebDAV fields (secret signals explicitly cleared on submit, cancel, and close).
		davURL := ui.NewSignal("")
		initVendor := "other"
		if req.reauth {
			initVendor = ""
		}
		davVendor := ui.NewSignal(initVendor)
		davUser := ui.NewSignal("")
		davPass := ui.NewSignal("").OwnedWrite()
		davBearer := ui.NewSignal("").OwnedWrite()

		dialogErr := ui.NewSignal("")
		working := ui.NewSignal(false)

		disposed := false
		isCurrentDialog := func() bool {
			return !disposed && modal.Peek() == req
		}

		var pollCancel context.CancelFunc
		stopPoll := func() {
			if pollCancel != nil {
				pollCancel()
				pollCancel = nil
			}
		}

		clearSecrets := func() {
			clientSecret.Set("")
			codeOrURL.Set("")
			davPass.Set("")
			davBearer.Set("")
		}
		ui.OnCleanup(func() {
			disposed = true
			stopPoll()
			clearSecrets()
		})

		closeDialog := func() {
			stopPoll()
			clearSecrets()
			if modal.Peek() == req {
				modal.Set(nil)
			}
		}

		ui.Text(title).Style(sectionTitleStyle, s.FontSize(15))

		ui.Show(func() bool {
			return dialogErr.Get() != ""
		}, func() {
			ui.Row().Style(bannerErrStyle).Children(func() {
				ui.Text(func() string { return dialogErr.Get() }).Style(errorTextStyle, s.Grow(1), s.MinWidth(0))
			})
		})

		ui.Column().Style(fieldGroupStyle).Children(func() {
			ui.Text("Provider").Style(fieldLabelStyle)
			ui.Select(provider, oauthProviders).Label("Provider").Disabled(req.reauth)
		})

		ui.Column().Style(fieldGroupStyle).Children(func() {
			ui.Text("Display Name").Style(fieldLabelStyle)
			ui.TextInput(displayName).Label("Display Name").Placeholder("My Account")
		})

		ui.Show(func() bool {
			return provider.Get() != "webdav"
		}, func() {
			ui.Column().Style(sectionStyle).Children(func() {
				ui.Column().Style(fieldGroupStyle).Children(func() {
					ui.Text("Client ID (optional)").Style(fieldLabelStyle)
					ui.TextInput(clientID).Label("Client ID").Placeholder("BYOCID Client ID")
				})
				ui.Column().Style(fieldGroupStyle).Children(func() {
					ui.Text("Client Secret (optional)").Style(fieldLabelStyle)
					ui.TextInput(clientSecret).Password(true).Label("Client Secret").Placeholder("BYOCID Client Secret")
				})
				ui.Checkbox(headless, "Headless / manual code")

				ui.Row().Style(rowCenterStyle).Children(func() {
					ui.Button("Start Authorization").Disabled(func() bool {
						return vs.client == nil || working.Get()
					}).OnClick(func() {
						if vs.client == nil {
							return
						}
						c := ui.Current()
						prov := provider.Peek()
						dn := strings.TrimSpace(displayName.Peek())
						cid := strings.TrimSpace(clientID.Peek())
						sec := clientSecret.Peek()
						hl := headless.Peek()
						clientSecret.Set("")
						stopPoll()
						dialogErr.Set("")
						working.Set(true)

						beforeUpdated := req.account.UpdatedAt
						beforeAccts := vs.client.Snapshot().Accounts
						beforeIDs := make(map[string]struct{}, len(beforeAccts))
						for _, a := range beforeAccts {
							beforeIDs[a.ID] = struct{}{}
						}

						go func() {
							var (
								sess *ipc.StartOAuthResult
								err  error
							)
							if req.reauth {
								res, callErr := vs.client.ReauthAccount(context.Background(), ipc.AccountReauthParams{
									AccountID:    req.account.ID,
									DisplayName:  dn,
									ClientID:     cid,
									ClientSecret: sec,
									Headless:     hl,
								})
								err = callErr
								sess = res.OAuth
							} else {
								res, callErr := vs.client.StartOAuth(context.Background(), ipc.StartOAuthParams{
									Provider:     prov,
									DisplayName:  dn,
									ClientID:     cid,
									ClientSecret: sec,
									Headless:     hl,
								})
								err = callErr
								if callErr == nil {
									cp := res
									sess = &cp
								}
							}
							c.Post(func() {
								if !isCurrentDialog() {
									if err != nil {
										vs.setError(err.Error())
									}
									return
								}
								working.Set(false)
								if err != nil {
									dialogErr.Set(err.Error())
									return
								}
								if sess == nil {
									dialogErr.Set("Authorization session was not returned by syncd.")
									return
								}
								oauthSession.Set(sess)
								if sess.Mode == "loopback" {
									stopPoll()
									pollCtx, cancel := context.WithCancel(context.Background())
									pollCancel = cancel
									targetID := sess.AccountID
									isReauth := req.reauth
									reauthAccID := req.account.ID
									client := vs.client
									go func() {
										ticker := time.NewTicker(500 * time.Millisecond)
										defer ticker.Stop()
										for {
											select {
											case <-pollCtx.Done():
												return
											case <-ticker.C:
											}
											if err := client.Refresh(pollCtx); err != nil {
												if pollCtx.Err() != nil {
													return
												}
												continue
											}
											snap := client.Snapshot()
											authorized := false
											for _, a := range snap.Accounts {
												if isReauth {
													if a.ID == reauthAccID && a.UpdatedAt.After(beforeUpdated) {
														authorized = true
														break
													}
													continue
												}
												if targetID != "" && a.ID == targetID {
													authorized = true
													break
												}
												if _, existed := beforeIDs[a.ID]; !existed {
													authorized = true
													break
												}
											}
											if authorized {
												c.Post(func() {
													if !isCurrentDialog() {
														return
													}
													stopPoll()
													closeDialog()
													vs.setInfo("Account authorized.")
												})
												return
											}
										}
									}()
								}
							})
						}()
					})
				})

				ui.Show(func() bool {
					return oauthSession.Get() != nil
				}, func() {
					ui.Column().Style(subPanelStyle).Children(func() {
						ui.Text("Authorization URL").Style(fieldLabelStyle)
						ui.Text(func() string {
							if sess := oauthSession.Get(); sess != nil {
								return sess.AuthURL
							}
							return ""
						}).Style(codeBoxStyle)
						ui.Row().Style(rowCenterStyle).Children(func() {
							ui.Button("Open in Browser").OnClick(func() {
								if sess := oauthSession.Peek(); sess != nil {
									vs.openURL(ui.Current(), sess.AuthURL)
								}
							})
						})

						ui.Show(func() bool {
							sess := oauthSession.Get()
							return sess != nil && strings.TrimSpace(sess.FallbackReason) != ""
						}, func() {
							ui.Row().Style(bannerWarnStyle).Children(func() {
								ui.Text(func() string {
									if sess := oauthSession.Get(); sess != nil {
										return sess.FallbackReason
									}
									return ""
								}).Style(mutedStyle, s.Grow(1), s.MinWidth(0))
							})
						})

						ui.Column().Style(fieldGroupStyle).Children(func() {
							ui.Text("Callback URL / Authorization Code").Style(fieldLabelStyle)
							ui.TextInput(codeOrURL).Password(true).Label("Callback URL or Code").Placeholder("Paste code or callback URL")
						})

						ui.Row().Style(rowCenterStyle, s.Justify(s.End)).Children(func() {
							ui.PrimaryButton("Complete Authorization").Disabled(func() bool {
								return vs.client == nil || working.Get()
							}).OnClick(func() {
								if vs.client == nil {
									return
								}
								sess := oauthSession.Peek()
								if sess == nil {
									dialogErr.Set("Start authorization first.")
									return
								}
								code := strings.TrimSpace(codeOrURL.Peek())
								codeOrURL.Set("")
								if code == "" {
									dialogErr.Set("Authorization code or callback URL is required.")
									return
								}
								c := ui.Current()
								stopPoll()
								dialogErr.Set("")
								working.Set(true)
								go func() {
									_, err := vs.client.CompleteOAuth(context.Background(), ipc.CompleteOAuthParams{
										SessionID:         sess.SessionID,
										CodeOrCallbackURL: code,
									})
									c.Post(func() {
										if !isCurrentDialog() {
											if err != nil {
												vs.setError(err.Error())
											} else {
												vs.setInfo("Account authorized.")
											}
											return
										}
										working.Set(false)
										if err != nil {
											dialogErr.Set(err.Error())
											return
										}
										closeDialog()
										vs.setInfo("Account authorized.")
									})
								}()
							})
						})
					})
				})

				ui.Row().Style(rowCenterStyle, s.Justify(s.End)).Children(func() {
					ui.Button("Cancel").OnClick(closeDialog)
				})
			})
		}, func() {
			// WebDAV branch.
			ui.Column().Style(sectionStyle).Children(func() {
				ui.Column().Style(fieldGroupStyle).Children(func() {
					ui.Text("Server URL").Style(fieldLabelStyle)
					ui.TextInput(davURL).Label("Server URL").Placeholder("https://cloud.example.com/remote.php/dav/files/user/")
				})
				ui.Column().Style(fieldGroupStyle).Children(func() {
					ui.Text("Vendor").Style(fieldLabelStyle)
					if req.reauth {
						ui.SelectNamed(davVendor, webdavReauthVendors, func(v string) string {
							if v == "" {
								return "Unchanged"
							}
							return v
						}).Label("Vendor")
					} else {
						ui.Select(davVendor, webdavVendors).Label("Vendor")
					}
				})
				ui.Column().Style(fieldGroupStyle).Children(func() {
					ui.Text("Username").Style(fieldLabelStyle)
					ui.TextInput(davUser).Label("Username").Placeholder("Username")
				})
				ui.Column().Style(fieldGroupStyle).Children(func() {
					ui.Text("Password").Style(fieldLabelStyle)
					ui.TextInput(davPass).Password(true).Label("Password").Placeholder("Password")
				})
				ui.Column().Style(fieldGroupStyle).Children(func() {
					ui.Text("Bearer Token (optional)").Style(fieldLabelStyle)
					ui.TextInput(davBearer).Password(true).Label("Bearer Token").Placeholder("Bearer token")
				})

				ui.Row().Style(rowCenterStyle, s.Justify(s.End)).Children(func() {
					ui.Button("Cancel").OnClick(closeDialog)
					submitLabel := "Save Account"
					if req.reauth {
						submitLabel = "Save Credentials"
					}
					ui.PrimaryButton(submitLabel).Disabled(func() bool {
						return vs.client == nil || working.Get()
					}).OnClick(func() {
						if vs.client == nil {
							return
						}
						rawURL := strings.TrimSpace(davURL.Peek())
						dn := strings.TrimSpace(displayName.Peek())
						vendor := davVendor.Peek()
						user := strings.TrimSpace(davUser.Peek())
						pass := davPass.Peek()
						bearer := davBearer.Peek()
						davPass.Set("")
						davBearer.Set("")

						if rawURL != "" && !strings.HasPrefix(strings.ToLower(rawURL), "http://") && !strings.HasPrefix(strings.ToLower(rawURL), "https://") {
							dialogErr.Set("Server URL must start with http:// or https://.")
							return
						}
						if !req.reauth && rawURL == "" {
							dialogErr.Set("Server URL is required.")
							return
						}

						c := ui.Current()
						dialogErr.Set("")
						working.Set(true)
						go func() {
							var err error
							if req.reauth {
								_, err = vs.client.ReauthAccount(context.Background(), ipc.AccountReauthParams{
									AccountID:   req.account.ID,
									DisplayName: dn,
									URL:         rawURL,
									Vendor:      vendor,
									User:        user,
									Password:    pass,
									BearerToken: bearer,
								})
							} else {
								_, err = vs.client.AddWebDAV(context.Background(), ipc.AddWebDAVParams{
									DisplayName: dn,
									URL:         rawURL,
									Vendor:      vendor,
									User:        user,
									Password:    pass,
									BearerToken: bearer,
								})
							}
							c.Post(func() {
								if !isCurrentDialog() {
									if err != nil {
										vs.setError(err.Error())
									} else {
										vs.setInfo("WebDAV account saved.")
									}
									return
								}
								working.Set(false)
								if err != nil {
									dialogErr.Set(err.Error())
									return
								}
								closeDialog()
								vs.setInfo("WebDAV account saved.")
							})
						}()
					})
				})
			})
		})
	})
}

func renderMappingDialog(vs *viewState, modal *ui.Signal[*mappingModalReq]) {
	ui.DialogFor(modal, func(req *mappingModalReq, panel ui.Element) {
		title := "New Mapping"
		initSnap := vs.snapshot.Peek()
		initAccID := ""
		if len(initSnap.Accounts) > 0 {
			initAccID = initSnap.Accounts[0].ID
		}
		initLocal := ""
		initRemote := ""
		initMode := "two_way"
		initBackupDel := false
		initPolicy := "inherit"
		initPoll := "0"
		if req.edit {
			title = "Edit Mapping"
			initAccID = req.mapping.AccountID
			initLocal = req.mapping.LocalRoot
			initRemote = req.mapping.RemoteRoot
			if req.mapping.Mode != "" {
				initMode = req.mapping.Mode
			}
			initBackupDel = req.mapping.BackupDeleteRemote
			if req.mapping.ConflictPolicy != "" {
				initPolicy = req.mapping.ConflictPolicy
			}
			initPoll = strconv.Itoa(req.mapping.PollIntervalSec)
		}

		panel.Label(title).Style(dialogPanelStyle)

		accountID := ui.NewSignal(initAccID)
		localRoot := ui.NewSignal(initLocal)
		remoteRoot := ui.NewSignal(initRemote)
		mode := ui.NewSignal(initMode)
		backupDeleteRemote := ui.NewSignal(initBackupDel)
		conflictPolicy := ui.NewSignal(initPolicy)
		pollIntervalStr := ui.NewSignal(initPoll)

		browserOpen := ui.NewSignal(false)
		browsePath := ui.NewSignal("")
		browseEntries := ui.NewSignalFunc([]ipc.RemoteTreeEntry(nil), nil)
		browseLoading := ui.NewSignal(false)
		browseErr := ui.NewSignal("")

		dialogErr := ui.NewSignal("")
		working := ui.NewSignal(false)

		disposed := false
		isCurrentDialog := func() bool {
			return !disposed && modal.Peek() == req
		}
		ui.OnCleanup(func() {
			disposed = true
		})

		loadSeq := 0
		loadRemoteDirs := func(c *ui.Context, targetPath string) {
			if vs.client == nil {
				return
			}
			accID := accountID.Peek()
			if accID == "" {
				browseErr.Set("Select an account first.")
				return
			}
			loadSeq++
			seq := loadSeq
			targetPath = cleanRemoteRelPath(targetPath)
			browsePath.Set(targetPath)
			browseLoading.Set(true)
			browseErr.Set("")
			driveID := ""
			if req.edit {
				driveID = req.mapping.RemoteDriveID
			}
			go func() {
				entries, err := vs.client.ListRemoteTree(context.Background(), ipc.RemoteListTreeParams{
					AccountID:     accID,
					RemoteDriveID: driveID,
					Path:          targetPath,
					Recursive:     false,
				})
				c.Post(func() {
					if !isCurrentDialog() || seq != loadSeq {
						return
					}
					browseLoading.Set(false)
					if err != nil {
						browseErr.Set(err.Error())
						browseEntries.Set(nil)
						return
					}
					var dirs []ipc.RemoteTreeEntry
					for _, e := range entries {
						if e.IsDir {
							dirs = append(dirs, e)
						}
					}
					slices.SortFunc(dirs, func(a, b ipc.RemoteTreeEntry) int {
						return strings.Compare(strings.ToLower(a.RelPath), strings.ToLower(b.RelPath))
					})
					browseEntries.Set(dirs)
				})
			}()
		}

		ui.Text(title).Style(sectionTitleStyle, s.FontSize(15))

		ui.Show(func() bool {
			return dialogErr.Get() != ""
		}, func() {
			ui.Row().Style(bannerErrStyle).Children(func() {
				ui.Text(func() string { return dialogErr.Get() }).Style(errorTextStyle, s.Grow(1), s.MinWidth(0))
			})
		})

		ui.Column().Style(fieldGroupStyle).Children(func() {
			ui.Text("Account").Style(fieldLabelStyle)
			ui.SelectNamed(accountID, func() []string {
				accs := vs.snapshot.Get().Accounts
				ids := make([]string, 0, len(accs))
				for _, a := range accs {
					ids = append(ids, a.ID)
				}
				return ids
			}, func(id string) string {
				return accountDisplayName(vs.snapshot.Get(), id)
			}).Label("Account").Disabled(req.edit)
		})

		ui.Column().Style(fieldGroupStyle).Children(func() {
			ui.Text("Local Directory").Style(fieldLabelStyle)
			ui.Row().Style(rowCenterStyle).Children(func() {
				ui.TextInput(localRoot).Label("Local Directory").Placeholder("/path/to/local/folder").Style(s.Grow(1), s.MinWidth(0))
				ui.Button("Browse…").OnClick(func() {
					vs.pickDir(ui.Current(), "Select Local Folder", func(chosen string) {
						if !isCurrentDialog() {
							return
						}
						localRoot.Set(chosen)
					})
				})
			})
		})

		ui.Column().Style(fieldGroupStyle).Children(func() {
			ui.Text("Remote Directory").Style(fieldLabelStyle)
			ui.Row().Style(rowCenterStyle).Children(func() {
				ui.TextInput(remoteRoot).Label("Remote Directory").Placeholder("/ or Docs").Style(s.Grow(1), s.MinWidth(0))
				ui.Button("Load Remote").OnClick(func() {
					browserOpen.Set(true)
					loadRemoteDirs(ui.Current(), remoteRoot.Peek())
				})
			})
		})

		ui.Show(browserOpen.Get, func() {
			ui.Column().Style(subPanelStyle).Children(func() {
				ui.Row().Style(rowCenterStyle).Children(func() {
					ui.Text(func() string {
						p := browsePath.Get()
						if p == "" {
							return "Remote: /"
						}
						return "Remote: /" + p
					}).Style(smallMutedStyle, s.Grow(1), s.MinWidth(0))
					ui.Button("Up").Disabled(func() bool {
						return browsePath.Get() == "" || browseLoading.Get()
					}).OnClick(func() {
						loadRemoteDirs(ui.Current(), parentRemoteRelPath(browsePath.Peek()))
					})
					ui.Button("Use This Folder").OnClick(func() {
						remoteRoot.Set(browsePath.Peek())
						browserOpen.Set(false)
					})
				})

				ui.Show(func() bool {
					return browseErr.Get() != ""
				}, func() {
					ui.Text(func() string { return browseErr.Get() }).Style(errorTextStyle)
				})

				ui.Show(browseLoading.Get, func() {
					ui.Text("Loading folders…").Style(smallMutedStyle)
				}, func() {
					ui.Show(func() bool {
						return len(browseEntries.Get()) > 0
					}, func() {
						ui.ScrollView().Style(s.MaxHeight(140)).Children(func() {
							ui.Column().Style(s.Gap(4)).Children(func() {
								ui.For(browseEntries.Get, func(e ipc.RemoteTreeEntry) string {
									return e.RelPath
								}, func(e ipc.RemoteTreeEntry) {
									name := path.Base(cleanRemoteRelPath(e.RelPath))
									ui.Button(name).Label("Open folder " + e.RelPath).Style(s.Justify(s.Start)).OnClick(func() {
										loadRemoteDirs(ui.Current(), e.RelPath)
									})
								})
							})
						})
					}, func() {
						ui.Text("No subfolders").Style(smallMutedStyle)
					})
				})
			})
		})

		ui.Row().Style(rowStyle).Children(func() {
			ui.Column().Style(fieldGroupStyle, s.Grow(1), s.MinWidth(0)).Children(func() {
				ui.Text("Mode").Style(fieldLabelStyle)
				ui.Select(mode, mappingModes).Label("Mode")
			})
			ui.Column().Style(fieldGroupStyle, s.Grow(1), s.MinWidth(0)).Children(func() {
				ui.Text("Conflict Policy").Style(fieldLabelStyle)
				ui.Select(conflictPolicy, conflictPolicies).Label("Conflict Policy")
			})
		})

		ui.Show(func() bool {
			return mode.Get() == "backup"
		}, func() {
			ui.Checkbox(backupDeleteRemote, "backup_delete_remote")
		})

		ui.Column().Style(fieldGroupStyle).Children(func() {
			ui.Text("Poll Interval (seconds)").Style(fieldLabelStyle)
			ui.TextInput(pollIntervalStr).Label("Poll Interval (seconds)").Placeholder("0 (default)")
		})

		ui.Row().Style(rowCenterStyle, s.Justify(s.End)).Children(func() {
			ui.Button("Cancel").OnClick(func() {
				modal.Set(nil)
			})
			submitLabel := "Create Mapping"
			if req.edit {
				submitLabel = "Save Mapping"
			}
			ui.PrimaryButton(submitLabel).Disabled(func() bool {
				return vs.client == nil || working.Get()
			}).OnClick(func() {
				if vs.client == nil {
					return
				}
				accID := strings.TrimSpace(accountID.Peek())
				local := strings.TrimSpace(localRoot.Peek())
				remote := strings.TrimSpace(remoteRoot.Peek())
				md := mode.Peek()
				delRemote := md == "backup" && backupDeleteRemote.Peek()
				policy := conflictPolicy.Peek()
				pollRaw := strings.TrimSpace(pollIntervalStr.Peek())
				pollSec := 0
				if pollRaw != "" {
					v, err := strconv.Atoi(pollRaw)
					if err != nil || v < 0 {
						dialogErr.Set("Poll Interval must be a non-negative integer.")
						return
					}
					pollSec = v
				}
				if accID == "" {
					dialogErr.Set("Account is required.")
					return
				}
				if local == "" {
					dialogErr.Set("Local directory is required.")
					return
				}

				c := ui.Current()
				dialogErr.Set("")
				working.Set(true)
				go func() {
					var err error
					if req.edit {
						_, err = vs.client.UpdateMapping(context.Background(), ipc.MappingUpdateParams{
							MappingID:          req.mapping.ID,
							LocalRoot:          &local,
							RemoteRoot:         &remote,
							Mode:               &md,
							BackupDeleteRemote: &delRemote,
							ConflictPolicy:     &policy,
							PollIntervalSec:    &pollSec,
						})
					} else {
						_, err = vs.client.CreateMapping(context.Background(), ipc.MappingCreateParams{
							AccountID:          accID,
							LocalRoot:          local,
							RemoteRoot:         remote,
							Mode:               md,
							BackupDeleteRemote: delRemote,
							ConflictPolicy:     policy,
							PollIntervalSec:    pollSec,
						})
					}
					c.Post(func() {
						if !isCurrentDialog() {
							if err != nil {
								vs.setError(err.Error())
							} else if req.edit {
								vs.setInfo("Mapping updated.")
							} else {
								vs.setInfo("Mapping created.")
							}
							return
						}
						working.Set(false)
						if err != nil {
							dialogErr.Set(err.Error())
							return
						}
						modal.Set(nil)
						if req.edit {
							vs.setInfo("Mapping updated.")
						} else {
							vs.setInfo("Mapping created.")
						}
					})
				}()
			})
		})
	})
}

func cleanRemoteRelPath(raw string) string {
	raw = strings.ReplaceAll(strings.TrimSpace(raw), "\\", "/")
	raw = strings.TrimPrefix(raw, "/")
	raw = strings.TrimSuffix(raw, "/")
	if raw == "" || raw == "." {
		return ""
	}
	cleaned := path.Clean(raw)
	if cleaned == "." || cleaned == "/" {
		return ""
	}
	return cleaned
}

func parentRemoteRelPath(raw string) string {
	cleaned := cleanRemoteRelPath(raw)
	if cleaned == "" {
		return ""
	}
	parent := path.Dir(cleaned)
	if parent == "." || parent == "/" {
		return ""
	}
	return parent
}
