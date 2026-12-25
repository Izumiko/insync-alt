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
	proxyModes          = []string{"direct", "http", "socks5"}
	mappingModes        = []string{"two_way", "backup", "download"}
	selectiveDefaults   = []string{"include", "exclude"}
	conflictPolicies    = []string{"inherit", "queue", "auto_rename"}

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

	downloadBadgeStyle = s.Of(
		s.Padding(2, 7),
		s.Radius(999),
		s.Background(s.Palette.Accent.Alpha(0.14)),
		s.BorderWidth(1),
		s.BorderColor(s.Palette.Accent.Alpha(0.45)),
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

type proxyModalReq struct {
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
		return tr("accounts.unknown")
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

func isDownloadMapping(snap ipcclient.Snapshot, mappingID string) bool {
	m, ok := findMapping(snap, mappingID)
	return ok && strings.EqualFold(strings.TrimSpace(m.Mode), "download")
}

func mappingModeBadgeStyle(mode string) s.Attr {
	switch strings.ToLower(strings.TrimSpace(mode)) {
	case "backup":
		return backupBadgeStyle
	case "download":
		return downloadBadgeStyle
	default:
		return badgePillStyle
	}
}

func friendlySelectiveDefault(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "include":
		return tr("selective.default.include")
	case "exclude":
		return tr("selective.default.exclude")
	default:
		return raw
	}
}

func friendlyDriveType(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "":
		return tr("drive_type.default")
	case "personal":
		return tr("drive_type.personal")
	case "business":
		return tr("drive_type.business")
	case "team_drive":
		return tr("drive_type.team_drive")
	case "documentlibrary":
		return tr("drive_type.document_library")
	case "shared_folder":
		return tr("drive_type.shared_folder")
	case "dropbox_namespace":
		return tr("drive_type.dropbox_namespace")
	case "shared_with_me":
		return tr("drive_type.shared_with_me")
	default:
		return raw
	}
}

func formatRemoteDriveLabel(d ipc.RemoteDriveInfo) string {
	name := strings.TrimSpace(d.Name)
	dt := ""
	if strings.TrimSpace(d.DriveType) != "" {
		dt = friendlyDriveType(d.DriveType)
	}
	if name == "" {
		if dt != "" {
			name = dt
		} else if strings.TrimSpace(d.ID) != "" {
			name = strings.TrimSpace(d.ID)
		} else {
			name = tr("drive_type.default")
		}
	}
	label := name
	if dt != "" && !strings.EqualFold(name, dt) {
		label = trf("mapping_dialog.space_label_with_type", map[string]any{
			"name": name,
			"type": dt,
		})
	}
	if d.ReadOnly {
		label = trf("mapping_dialog.space_label_readonly", map[string]any{
			"label": label,
		})
	}
	return label
}

func mappingSpaceBadges(m ipc.MappingInfo) []func() string {
	dt := strings.TrimSpace(m.RemoteDriveType)
	id := strings.TrimSpace(m.RemoteDriveID)
	rootID := strings.TrimSpace(m.RemoteRootID)
	if dt == "" && id == "" && rootID == "" {
		return nil
	}
	var badges []func() string
	if dt != "" {
		badges = append(badges, func() string { return friendlyDriveType(dt) })
	} else if id != "" {
		badges = append(badges, func() string { return id })
	}
	if rootID != "" {
		badges = append(badges, func() string { return tr("mappings.space_pinned") })
	}
	return badges
}

type remoteSpaceRef struct {
	DriveID   string
	DriveType string
	RootID    string
}

func (r remoteSpaceRef) key() string {
	return r.DriveType + "\x00" + r.DriveID + "\x00" + r.RootID
}

func parseRemoteSpaceKey(k string) remoteSpaceRef {
	parts := strings.SplitN(k, "\x00", 3)
	var ref remoteSpaceRef
	if len(parts) > 0 {
		ref.DriveType = parts[0]
	}
	if len(parts) > 1 {
		ref.DriveID = parts[1]
	}
	if len(parts) > 2 {
		ref.RootID = parts[2]
	}
	return ref
}

type pinnedSharedFolder struct {
	TopRelPath string
	DriveID    string
	DriveType  string
	RootID     string
}

type spaceSelectionInput struct {
	PrevDriveType       string
	NextDriveType       string
	Mode                string
	SelectiveDefault    string
	ModeOverridden      bool
	SelectiveOverridden bool
}

type spaceSelectionResult struct {
	Mode             string
	SelectiveDefault string
}

func applySpaceSelectionDefaults(in spaceSelectionInput) spaceSelectionResult {
	prevDT := strings.ToLower(strings.TrimSpace(in.PrevDriveType))
	nextDT := strings.ToLower(strings.TrimSpace(in.NextDriveType))
	mode := strings.TrimSpace(in.Mode)
	if mode == "" {
		mode = "two_way"
	}
	selDef := strings.TrimSpace(in.SelectiveDefault)
	if selDef == "" {
		selDef = "include"
	}

	if nextDT == "shared_with_me" {
		if !in.ModeOverridden {
			mode = "download"
		}
		if !in.SelectiveOverridden {
			selDef = "exclude"
		}
	} else if prevDT == "shared_with_me" && nextDT != "shared_with_me" {
		if !in.ModeOverridden && mode == "download" {
			mode = "two_way"
		}
		if !in.SelectiveOverridden && selDef == "exclude" {
			selDef = "include"
		}
	}
	return spaceSelectionResult{
		Mode:             mode,
		SelectiveDefault: selDef,
	}
}

type useFolderTarget struct {
	Space      remoteSpaceRef
	RemoteRoot string
}

func resolveUseFolderTarget(space remoteSpaceRef, browsePath string, pinned pinnedSharedFolder) useFolderTarget {
	cleanedPath := cleanRemoteRelPath(browsePath)
	if strings.EqualFold(strings.TrimSpace(space.DriveType), "shared_with_me") && strings.TrimSpace(space.RootID) == "" {
		if cleanedPath == "" || (pinned.TopRelPath == "" && pinned.DriveType == "" && pinned.RootID == "" && pinned.DriveID == "") {
			return useFolderTarget{
				Space: remoteSpaceRef{
					DriveType: "shared_with_me",
				},
				RemoteRoot: cleanedPath,
			}
		}
		top := cleanRemoteRelPath(pinned.TopRelPath)
		rel := ""
		if top != "" {
			if stripped, ok := stripRemoteRootPrefix(cleanedPath, top); ok {
				rel = stripped
			} else if cleanedPath != top {
				rel = cleanedPath
			}
		} else {
			rel = cleanedPath
		}
		return useFolderTarget{
			Space: remoteSpaceRef{
				DriveID:   strings.TrimSpace(pinned.DriveID),
				DriveType: strings.TrimSpace(pinned.DriveType),
				RootID:    strings.TrimSpace(pinned.RootID),
			},
			RemoteRoot: rel,
		}
	}
	return useFolderTarget{
		Space:      space,
		RemoteRoot: cleanedPath,
	}
}

func buildInitialSelectiveRules(checkedPaths []string, remoteRoot string) []ipc.SelectiveRuleDTO {
	root := cleanRemoteRelPath(remoteRoot)
	seen := make(map[string]struct{}, len(checkedPaths))
	var rules []ipc.SelectiveRuleDTO
	for _, raw := range checkedPaths {
		cleaned := cleanRemoteRelPath(raw)
		if cleaned == "" {
			continue
		}
		rel := cleaned
		if root != "" {
			var ok bool
			rel, ok = stripRemoteRootPrefix(cleaned, root)
			if !ok || rel == "" {
				continue
			}
		}
		if _, dup := seen[rel]; dup {
			continue
		}
		seen[rel] = struct{}{}
		rules = append(rules, ipc.SelectiveRuleDTO{
			RelPath: rel,
			Rule:    "include",
		})
	}
	slices.SortFunc(rules, func(a, b ipc.SelectiveRuleDTO) int {
		return strings.Compare(a.RelPath, b.RelPath)
	})
	return rules
}

func renderAccountsMappingsTab(vs *viewState) {
	accountModal := ui.NewSignal[*accountModalReq](nil)
	proxyModal := ui.NewSignal[*proxyModalReq](nil)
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
					ui.Text(func() string { return tr("accounts.section") }).Style(sectionTitleStyle)
					ui.Spacer()
					ui.PrimaryButton(func() string { return tr("accounts.add") }).Disabled(func() bool {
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
								proxyModal.Set(&proxyModalReq{account: a})
							}, func() {
								accountModal.Set(&accountModalReq{reauth: true, account: a})
							}, func() {
								confirmRemoveAcc.Set(a)
								confirmRemoveAccOpen.Set(true)
							})
						})
					})
				}, func() {
					ui.Text(func() string { return tr("accounts.empty") }).Style(mutedStyle)
				})
			})

			// Mappings section.
			ui.Column().Style(cardStyle).Children(func() {
				ui.Row().Style(rowCenterStyle).Children(func() {
					ui.Text(func() string { return tr("mappings.section") }).Style(sectionTitleStyle)
					ui.Spacer()
					ui.PrimaryButton(func() string { return tr("mappings.new") }).Disabled(func() bool {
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
					ui.Text(func() string { return tr("mappings.empty") }).Style(mutedStyle)
				})
			})
		})
	})

	renderAccountDialog(vs, accountModal)
	renderProxyDialog(vs, proxyModal)
	renderMappingDialog(vs, mappingModal)

	renderConfirmDialog(confirmRemoveAccOpen,
		func() string { return tr("accounts.confirm_remove.title") },
		func() string {
			a := confirmRemoveAcc.Get()
			name := strings.TrimSpace(a.DisplayName)
			if name == "" {
				name = a.ID
			}
			return trf("accounts.confirm_remove.body", map[string]any{"name": name})
		},
		func() string { return tr("action.cancel") },
		func() string { return tr("action.remove") },
		func() {
			if vs.client == nil {
				return
			}
			accID := confirmRemoveAcc.Peek().ID
			vs.runAsync(ui.Current(), func(ctx context.Context) error {
				return vs.client.RemoveAccount(ctx, accID)
			}, func() {
				vs.setInfo(tr("accounts.removed"))
			})
		},
	)

	renderConfirmDialog(confirmDeleteMapOpen,
		func() string { return tr("mappings.confirm_delete.title") },
		func() string {
			m := confirmDeleteMap.Get()
			return trf("mappings.confirm_delete.body", map[string]any{
				"local":  m.LocalRoot,
				"remote": m.RemoteRoot,
			})
		},
		func() string { return tr("action.cancel") },
		func() string { return tr("action.delete") },
		func() {
			if vs.client == nil {
				return
			}
			mapID := confirmDeleteMap.Peek().ID
			vs.runAsync(ui.Current(), func(ctx context.Context) error {
				return vs.client.DeleteMapping(ctx, mapID)
			}, func() {
				vs.setInfo(tr("mappings.deleted"))
			})
		},
	)
}

func friendlyAccountProxyBadge(p ipc.ProxyInfo) string {
	mode := strings.ToLower(strings.TrimSpace(p.Mode))
	if mode == "" || mode == "direct" {
		return tr("proxy.badge.direct")
	}
	return trf("proxy.badge.endpoint", map[string]any{
		"mode":    strings.ToUpper(mode),
		"address": p.Address,
	})
}

func renderAccountRow(vs *viewState, a ipc.AccountInfo, onProxy, onReauth, onRemove func()) {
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
		ui.Text(func() string { return friendlyProvider(a.Provider) }).Style(badgePillStyle)
		ui.Column().Style(s.Grow(1), s.MinWidth(120), s.Gap(1)).Children(func() {
			ui.Text(name).Style(bodyStrongStyle)
			ui.Text(func() string { return friendlyAccountStatus(status) }).Style(smallMutedStyle)
		})
		ui.Text(func() string { return friendlyAccountProxyBadge(a.Proxy) }).Style(badgePillStyle)
		ui.Button(func() string { return tr("action.proxy") }).Label(func() string {
			return trf("mappings.action_target", map[string]any{"action": tr("action.proxy"), "target": name})
		}).Disabled(func() bool {
			return vs.client == nil || !vs.snapshot.Get().Connected || vs.busy.Get()
		}).OnClick(onProxy)
		ui.Button(func() string { return tr("action.reauth") }).Disabled(func() bool {
			return vs.client == nil || !vs.snapshot.Get().Connected || vs.busy.Get()
		}).OnClick(onReauth)
		ui.Button(func() string { return tr("action.remove") }).Disabled(func() bool {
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
			for _, badge := range mappingSpaceBadges(m) {
				ui.Text(badge).Style(badgePillStyle)
			}
			ui.Text(func() string { return friendlyMode(mode) }).Style(mappingModeBadgeStyle(mode))
			if mode == "backup" && m.BackupDeleteRemote {
				ui.Text(func() string { return tr("mappings.backup_delete_remote") }).Style(backupBadgeStyle)
			}
			if mode == "download" && m.DownloadDeleteLocal {
				ui.Text(func() string { return tr("mappings.download_delete_local") }).Style(downloadBadgeStyle)
			}
			if strings.EqualFold(strings.TrimSpace(m.SelectiveDefault), "exclude") {
				ui.Text(func() string { return tr("mappings.selective_opt_in") }).Style(badgePillStyle)
			}
			ui.Text(func() string { return friendlyPolicy(policy) }).Style(badgePillStyle)
			ui.Text(func() string { return friendlySyncStatus(status) }).Style(smallMutedStyle)
		})

		ui.Row().Style(rowCenterStyle, s.Wrap(true)).Children(func() {
			ui.Text(func() string {
				return accountDisplayName(vs.snapshot.Get(), m.AccountID)
			}).Style(smallMutedStyle)
			if m.PollIntervalSec > 0 {
				ui.Text(func() string {
					return trf("mappings.poll_sec", map[string]any{"sec": m.PollIntervalSec})
				}).Style(smallMutedStyle)
			}
			ui.Spacer()
			pauseAction := func() string {
				if m.Paused {
					return tr("action.resume")
				}
				return tr("action.pause")
			}
			ui.Button(pauseAction).Label(func() string {
				return trf("mappings.action_target", map[string]any{"action": pauseAction(), "target": m.LocalRoot})
			}).Disabled(func() bool {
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
			ui.Button(func() string { return tr("action.scan") }).Label(func() string {
				return trf("mappings.action_target", map[string]any{"action": tr("action.scan"), "target": m.LocalRoot})
			}).Disabled(func() bool {
				return vs.client == nil || !vs.snapshot.Get().Connected || vs.busy.Get()
			}).OnClick(func() {
				if vs.client == nil {
					return
				}
				vs.runAsync(ui.Current(), func(ctx context.Context) error {
					return vs.client.TriggerScan(ctx, m.ID)
				}, func() {
					vs.setInfo(tr("overview.info.scan_requested"))
				})
			})
			ui.Button(func() string { return tr("action.edit") }).Label(func() string {
				return trf("mappings.action_target", map[string]any{"action": tr("action.edit"), "target": m.LocalRoot})
			}).Disabled(func() bool {
				return vs.client == nil || !vs.snapshot.Get().Connected || vs.busy.Get()
			}).OnClick(onEdit)
			ui.Button(func() string { return tr("action.delete") }).Label(func() string {
				return trf("mappings.action_target", map[string]any{"action": tr("action.delete"), "target": m.LocalRoot})
			}).Disabled(func() bool {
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
		titleKey := "account_dialog.add_title"
		initProvider := "onedrive"
		initName := ""
		initProxyMode := "direct"
		initProxyAddr := ""
		initProxyUser := ""
		if req.reauth {
			titleKey = "account_dialog.reauth_title"
			initProvider = normalizeUIProvider(req.account.Provider)
			initName = req.account.DisplayName
			if m := strings.ToLower(strings.TrimSpace(req.account.Proxy.Mode)); m != "" {
				initProxyMode = m
			}
			initProxyAddr = req.account.Proxy.Address
			initProxyUser = req.account.Proxy.Username
		}

		panel.Label(func() string { return tr(titleKey) }).Style(dialogPanelStyle)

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

		// Per-account proxy fields.
		proxyMode := ui.NewSignal(initProxyMode)
		proxyAddr := ui.NewSignal(initProxyAddr)
		proxyUser := ui.NewSignal(initProxyUser)
		proxyPass := ui.NewSignal("").OwnedWrite()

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
			proxyPass.Set("")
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

		readProxyInput := func(clearPassAfter bool) (*ipc.ProxyInput, bool) {
			mode := strings.ToLower(strings.TrimSpace(proxyMode.Peek()))
			if mode == "" {
				mode = "direct"
			}
			addr := strings.TrimSpace(proxyAddr.Peek())
			user := strings.TrimSpace(proxyUser.Peek())
			pass := proxyPass.Peek()
			if clearPassAfter {
				proxyPass.Set("")
			}
			if mode != "direct" && addr == "" {
				dialogErr.Set(tr("proxy_dialog.err_address_required"))
				return nil, false
			}
			return &ipc.ProxyInput{
				Mode:     mode,
				Address:  addr,
				Username: user,
				Password: pass,
			}, true
		}

		ui.Text(func() string { return tr(titleKey) }).Style(sectionTitleStyle, s.FontSize(15))

		ui.Show(func() bool {
			return dialogErr.Get() != ""
		}, func() {
			ui.Row().Style(bannerErrStyle).Children(func() {
				ui.Text(func() string { return dialogErr.Get() }).Style(errorTextStyle, s.Grow(1), s.MinWidth(0))
			})
		})

		ui.Row().Style(rowStyle).Children(func() {
			ui.Column().Style(fieldGroupStyle, s.Grow(1), s.MinWidth(0)).Children(func() {
				ui.Text(func() string { return tr("account_dialog.provider") }).Style(fieldLabelStyle)
				ui.SelectNamed(provider, oauthProviders, friendlyProvider).Label(func() string { return tr("account_dialog.provider") }).Disabled(req.reauth)
			})
			ui.Column().Style(fieldGroupStyle, s.Grow(1), s.MinWidth(0)).Children(func() {
				ui.Text(func() string { return tr("account_dialog.display_name") }).Style(fieldLabelStyle)
				ui.TextInput(displayName).Label(func() string { return tr("account_dialog.display_name") }).Placeholder(func() string { return tr("account_dialog.display_name_placeholder") })
			})
		})

		ui.Row().Style(rowStyle).Children(func() {
			ui.Column().Style(fieldGroupStyle, s.Grow(1), s.MinWidth(0)).Children(func() {
				ui.Text(func() string { return tr("proxy_dialog.mode") }).Style(fieldLabelStyle)
				ui.SelectNamed(proxyMode, proxyModes, friendlyProxyMode).Label(func() string { return tr("proxy_dialog.mode") })
			})
			ui.Show(func() bool {
				return proxyMode.Get() != "direct"
			}, func() {
				ui.Column().Style(fieldGroupStyle, s.Grow(1), s.MinWidth(0)).Children(func() {
					ui.Text(func() string { return tr("proxy_dialog.address") }).Style(fieldLabelStyle)
					ui.TextInput(proxyAddr).Label(func() string { return tr("proxy_dialog.address") }).Placeholder(func() string { return tr("proxy_dialog.address_placeholder") })
				})
			})
		})
		ui.Show(func() bool {
			return proxyMode.Get() != "direct"
		}, func() {
			ui.Row().Style(rowStyle).Children(func() {
				ui.Column().Style(fieldGroupStyle, s.Grow(1), s.MinWidth(0)).Children(func() {
					ui.Text(func() string { return tr("proxy_dialog.username") }).Style(fieldLabelStyle)
					ui.TextInput(proxyUser).Label(func() string { return tr("proxy_dialog.username_label") }).Placeholder(func() string { return tr("proxy_dialog.username_placeholder") })
				})
				ui.Column().Style(fieldGroupStyle, s.Grow(1), s.MinWidth(0)).Children(func() {
					ui.Text(func() string { return tr("proxy_dialog.password") }).Style(fieldLabelStyle)
					ui.TextInput(proxyPass).Password(true).Label(func() string { return tr("proxy_dialog.password_label") }).Placeholder(func() string {
						if req.reauth && req.account.Proxy.HasPassword {
							return tr("proxy_dialog.password_keep_placeholder")
						}
						return tr("proxy_dialog.password_placeholder")
					})
				})
			})
		})

		ui.Show(func() bool {
			return provider.Get() != "webdav"
		}, func() {
					ui.Column().Style(sectionStyle).Children(func() {
						ui.Row().Style(rowStyle).Children(func() {
							ui.Column().Style(fieldGroupStyle, s.Grow(1), s.MinWidth(0)).Children(func() {
								ui.Text(func() string { return tr("account_dialog.client_id") }).Style(fieldLabelStyle)
								ui.TextInput(clientID).Label(func() string { return tr("account_dialog.client_id_label") }).Placeholder(func() string { return tr("account_dialog.client_id_placeholder") })
							})
							ui.Column().Style(fieldGroupStyle, s.Grow(1), s.MinWidth(0)).Children(func() {
								ui.Text(func() string { return tr("account_dialog.client_secret") }).Style(fieldLabelStyle)
								ui.TextInput(clientSecret).Password(true).Label(func() string { return tr("account_dialog.client_secret_label") }).Placeholder(func() string { return tr("account_dialog.client_secret_placeholder") })
							})
						})
						ui.Checkbox(headless, tr("account_dialog.headless"))

						ui.Row().Style(rowCenterStyle).Children(func() {
							ui.Button(func() string { return tr("account_dialog.start_auth") }).Disabled(func() bool {
								return vs.client == nil || working.Get()
							}).OnClick(func() {
								if vs.client == nil {
									return
								}
								proxyInput, ok := readProxyInput(true)
								if !ok {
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
											Proxy:        proxyInput,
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
											Proxy:        proxyInput,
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
											dialogErr.Set(tr("account_dialog.err_no_session"))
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
															vs.setInfo(tr("account_dialog.info_authorized"))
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
								ui.Text(func() string { return tr("account_dialog.auth_url") }).Style(fieldLabelStyle)
								ui.Text(func() string {
									if sess := oauthSession.Get(); sess != nil {
										return sess.AuthURL
									}
									return ""
								}).Style(codeBoxStyle)
								ui.Row().Style(rowCenterStyle).Children(func() {
									ui.Button(func() string { return tr("account_dialog.open_browser") }).OnClick(func() {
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
									ui.Text(func() string { return tr("account_dialog.callback_label") }).Style(fieldLabelStyle)
									ui.TextInput(codeOrURL).Password(true).Label(func() string { return tr("account_dialog.callback_access_label") }).Placeholder(func() string { return tr("account_dialog.callback_placeholder") })
								})

								ui.Row().Style(rowCenterStyle, s.Justify(s.End)).Children(func() {
									ui.PrimaryButton(func() string { return tr("account_dialog.complete_auth") }).Disabled(func() bool {
										return vs.client == nil || working.Get()
									}).OnClick(func() {
										if vs.client == nil {
											return
										}
										sess := oauthSession.Peek()
										if sess == nil {
											dialogErr.Set(tr("account_dialog.err_start_first"))
											return
										}
										code := strings.TrimSpace(codeOrURL.Peek())
										codeOrURL.Set("")
										if code == "" {
											dialogErr.Set(tr("account_dialog.err_code_required"))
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
														vs.setInfo(tr("account_dialog.info_authorized"))
													}
													return
												}
												working.Set(false)
												if err != nil {
													dialogErr.Set(err.Error())
													return
												}
												closeDialog()
												vs.setInfo(tr("account_dialog.info_authorized"))
											})
										}()
									})
								})
							})
						})
					})
				}, func() {
					// WebDAV branch.
					ui.Column().Style(sectionStyle).Children(func() {
						ui.Row().Style(rowStyle).Children(func() {
							ui.Column().Style(fieldGroupStyle, s.Grow(1), s.MinWidth(0)).Children(func() {
								ui.Text(func() string { return tr("account_dialog.webdav_url") }).Style(fieldLabelStyle)
								ui.TextInput(davURL).Label(func() string { return tr("account_dialog.webdav_url") }).Placeholder(func() string { return tr("account_dialog.webdav_url_placeholder") })
							})
							ui.Column().Style(fieldGroupStyle).Children(func() {
								ui.Text(func() string { return tr("account_dialog.webdav_vendor") }).Style(fieldLabelStyle)
								if req.reauth {
									ui.SelectNamed(davVendor, webdavReauthVendors, friendlyWebDAVVendor).Label(func() string { return tr("account_dialog.webdav_vendor") })
								} else {
									ui.SelectNamed(davVendor, webdavVendors, friendlyWebDAVVendor).Label(func() string { return tr("account_dialog.webdav_vendor") })
								}
							})
						})
						ui.Row().Style(rowStyle).Children(func() {
							ui.Column().Style(fieldGroupStyle, s.Grow(1), s.MinWidth(0)).Children(func() {
								ui.Text(func() string { return tr("account_dialog.webdav_user") }).Style(fieldLabelStyle)
								ui.TextInput(davUser).Label(func() string { return tr("account_dialog.webdav_user") }).Placeholder(func() string { return tr("account_dialog.webdav_user") })
							})
							ui.Column().Style(fieldGroupStyle, s.Grow(1), s.MinWidth(0)).Children(func() {
								ui.Text(func() string { return tr("account_dialog.webdav_pass") }).Style(fieldLabelStyle)
								ui.TextInput(davPass).Password(true).Label(func() string { return tr("account_dialog.webdav_pass") }).Placeholder(func() string { return tr("account_dialog.webdav_pass") })
							})
						})
						ui.Column().Style(fieldGroupStyle).Children(func() {
							ui.Text(func() string { return tr("account_dialog.webdav_bearer") }).Style(fieldLabelStyle)
							ui.TextInput(davBearer).Password(true).Label(func() string { return tr("account_dialog.webdav_bearer_label") }).Placeholder(func() string { return tr("account_dialog.webdav_bearer_placeholder") })
						})
					})
				})

		ui.Row().Style(rowCenterStyle, s.Justify(s.End)).Children(func() {
			ui.Button(func() string { return tr("action.cancel") }).OnClick(closeDialog)
			ui.Show(func() bool {
				return provider.Get() == "webdav"
			}, func() {
				submitKey := "account_dialog.save_account"
				if req.reauth {
					submitKey = "account_dialog.save_credentials"
				}
				ui.PrimaryButton(func() string { return tr(submitKey) }).Disabled(func() bool {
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
						dialogErr.Set(tr("account_dialog.err_url_scheme"))
						return
					}
					if !req.reauth && rawURL == "" {
						dialogErr.Set(tr("account_dialog.err_url_required"))
						return
					}
					proxyInput, ok := readProxyInput(true)
					if !ok {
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
								Proxy:       proxyInput,
							})
						} else {
							_, err = vs.client.AddWebDAV(context.Background(), ipc.AddWebDAVParams{
								DisplayName: dn,
								URL:         rawURL,
								Vendor:      vendor,
								User:        user,
								Password:    pass,
								BearerToken: bearer,
								Proxy:       proxyInput,
							})
						}
						c.Post(func() {
							if !isCurrentDialog() {
								if err != nil {
									vs.setError(err.Error())
								} else {
									vs.setInfo(tr("account_dialog.info_webdav_saved"))
								}
								return
							}
							working.Set(false)
							if err != nil {
								dialogErr.Set(err.Error())
								return
							}
							closeDialog()
							vs.setInfo(tr("account_dialog.info_webdav_saved"))
						})
					}()
				})
			})
		})
	})
}

func renderProxyDialog(vs *viewState, modal *ui.Signal[*proxyModalReq]) {
	ui.DialogFor(modal, func(req *proxyModalReq, panel ui.Element) {
		panel.Label(func() string { return tr("proxy_dialog.title") }).Style(dialogPanelStyle)

		initMode := strings.ToLower(strings.TrimSpace(req.account.Proxy.Mode))
		if initMode == "" {
			initMode = "direct"
		}

		proxyMode := ui.NewSignal(initMode)
		proxyAddr := ui.NewSignal(req.account.Proxy.Address)
		proxyUser := ui.NewSignal(req.account.Proxy.Username)
		proxyPass := ui.NewSignal("").OwnedWrite()
		clearPass := ui.NewSignal(false)

		dialogErr := ui.NewSignal("")
		working := ui.NewSignal(false)

		disposed := false
		isCurrentDialog := func() bool {
			return !disposed && modal.Peek() == req
		}

		ui.OnCleanup(func() {
			disposed = true
			proxyPass.Set("")
		})

		closeDialog := func() {
			proxyPass.Set("")
			if modal.Peek() == req {
				modal.Set(nil)
			}
		}

		acctName := strings.TrimSpace(req.account.DisplayName)
		if acctName == "" {
			acctName = req.account.ID
		}

		ui.Text(func() string { return tr("proxy_dialog.title") }).Style(sectionTitleStyle, s.FontSize(15))
		ui.Text(acctName).Style(smallMutedStyle)

		ui.Show(func() bool {
			return dialogErr.Get() != ""
		}, func() {
			ui.Row().Style(bannerErrStyle).Children(func() {
				ui.Text(func() string { return dialogErr.Get() }).Style(errorTextStyle, s.Grow(1), s.MinWidth(0))
			})
		})

		ui.Column().Style(fieldGroupStyle).Children(func() {
			ui.Text(func() string { return tr("proxy_dialog.mode") }).Style(fieldLabelStyle)
			ui.SelectNamed(proxyMode, proxyModes, friendlyProxyMode).Label(func() string { return tr("proxy_dialog.mode") })
		})

		ui.Show(func() bool {
			return proxyMode.Get() != "direct"
		}, func() {
			ui.Column().Style(sectionStyle).Children(func() {
				ui.Column().Style(fieldGroupStyle).Children(func() {
					ui.Text(func() string { return tr("proxy_dialog.address") }).Style(fieldLabelStyle)
					ui.TextInput(proxyAddr).Label(func() string { return tr("proxy_dialog.address") }).Placeholder(func() string { return tr("proxy_dialog.address_placeholder") })
				})
				ui.Column().Style(fieldGroupStyle).Children(func() {
					ui.Text(func() string { return tr("proxy_dialog.username") }).Style(fieldLabelStyle)
					ui.TextInput(proxyUser).Label(func() string { return tr("proxy_dialog.username_label") }).Placeholder(func() string { return tr("proxy_dialog.username_placeholder") })
				})
				ui.Column().Style(fieldGroupStyle).Children(func() {
					ui.Text(func() string { return tr("proxy_dialog.password") }).Style(fieldLabelStyle)
					ui.TextInput(proxyPass).Password(true).Label(func() string { return tr("proxy_dialog.password_label") }).Placeholder(func() string {
						if req.account.Proxy.HasPassword {
							return tr("proxy_dialog.password_keep_placeholder")
						}
						return tr("proxy_dialog.password_placeholder")
					})
				})
				if req.account.Proxy.HasPassword {
					ui.Checkbox(clearPass, tr("proxy_dialog.clear_password"))
				}
			})
		})

		ui.Row().Style(rowCenterStyle, s.Justify(s.End)).Children(func() {
			ui.Button(func() string { return tr("action.cancel") }).OnClick(closeDialog)
			ui.PrimaryButton(func() string { return tr("proxy_dialog.save") }).Disabled(func() bool {
				return vs.client == nil || working.Get()
			}).OnClick(func() {
				if vs.client == nil {
					return
				}
				mode := strings.ToLower(strings.TrimSpace(proxyMode.Peek()))
				if mode == "" {
					mode = "direct"
				}
				addr := strings.TrimSpace(proxyAddr.Peek())
				user := strings.TrimSpace(proxyUser.Peek())
				pass := proxyPass.Peek()
				clearSaved := clearPass.Peek()
				proxyPass.Set("")

				if mode != "direct" && addr == "" {
					dialogErr.Set(tr("proxy_dialog.err_address_required"))
					return
				}

				c := ui.Current()
				dialogErr.Set("")
				working.Set(true)
				go func() {
					_, err := vs.client.SetAccountProxy(context.Background(), ipc.AccountSetProxyParams{
						AccountID: req.account.ID,
						Proxy: &ipc.ProxyInput{
							Mode:          mode,
							Address:       addr,
							Username:      user,
							Password:      pass,
							ClearPassword: clearSaved,
						},
					})
					c.Post(func() {
						if !isCurrentDialog() {
							if err != nil {
								vs.setError(err.Error())
							} else {
								vs.setInfo(tr("proxy_dialog.info_saved"))
							}
							return
						}
						working.Set(false)
						if err != nil {
							dialogErr.Set(err.Error())
							return
						}
						closeDialog()
						vs.setInfo(tr("proxy_dialog.info_saved"))
					})
				}()
			})
		})
	})
}

func renderMappingDialog(vs *viewState, modal *ui.Signal[*mappingModalReq]) {
	ui.DialogFor(modal, func(req *mappingModalReq, panel ui.Element) {
		titleKey := "mapping_dialog.new_title"
		initSnap := vs.snapshot.Peek()
		initAccID := ""
		if len(initSnap.Accounts) > 0 {
			initAccID = initSnap.Accounts[0].ID
		}
		initLocal := ""
		initRemote := ""
		initDriveID := ""
		initDriveType := ""
		initRootID := ""
		initMode := "two_way"
		initBackupDel := false
		initDownloadDel := false
		initSelectiveDef := "include"
		initPolicy := "inherit"
		initPoll := "0"
		if req.edit {
			titleKey = "mapping_dialog.edit_title"
			initAccID = req.mapping.AccountID
			initLocal = req.mapping.LocalRoot
			initRemote = req.mapping.RemoteRoot
			initDriveID = req.mapping.RemoteDriveID
			initDriveType = req.mapping.RemoteDriveType
			initRootID = req.mapping.RemoteRootID
			if req.mapping.Mode != "" {
				initMode = req.mapping.Mode
			}
			initBackupDel = req.mapping.BackupDeleteRemote
			initDownloadDel = req.mapping.DownloadDeleteLocal
			if req.mapping.SelectiveDefault != "" {
				initSelectiveDef = req.mapping.SelectiveDefault
			}
			if req.mapping.ConflictPolicy != "" {
				initPolicy = req.mapping.ConflictPolicy
			}
			initPoll = strconv.Itoa(req.mapping.PollIntervalSec)
		}

		panel.Label(func() string { return tr(titleKey) }).Style(dialogPanelStyle)

		initSpace := remoteSpaceRef{
			DriveID:   initDriveID,
			DriveType: initDriveType,
			RootID:    initRootID,
		}
		accountID := ui.NewSignal(initAccID)
		spaceKey := ui.NewSignal(initSpace.key())
		drives := ui.NewSignalFunc([]ipc.RemoteDriveInfo(nil), nil)
		drivesLoading := ui.NewSignal(false)
		drivesErr := ui.NewSignal("")
		pinnedLabel := ui.NewSignal("")

		siteSearchOpen := ui.NewSignal(false)
		siteQuery := ui.NewSignal("")
		siteResults := ui.NewSignalFunc([]ipc.RemoteSiteInfo(nil), nil)
		sitesLoading := ui.NewSignal(false)
		sitesErr := ui.NewSignal("")
		hasSearchedSites := ui.NewSignal(false)
		activeSiteID := ui.NewSignal("")
		activeSiteName := ui.NewSignal("")

		localRoot := ui.NewSignal(initLocal)
		remoteRoot := ui.NewSignal(initRemote)
		mode := ui.NewSignal(initMode)
		backupDeleteRemote := ui.NewSignal(initBackupDel)
		downloadDeleteLocal := ui.NewSignal(initDownloadDel)
		selectiveDefault := ui.NewSignal(initSelectiveDef)
		conflictPolicy := ui.NewSignal(initPolicy)
		pollIntervalStr := ui.NewSignal(initPoll)

		browserOpen := ui.NewSignal(false)
		browsePath := ui.NewSignal("")
		browseEntries := ui.NewSignalFunc([]ipc.RemoteTreeEntry(nil), nil)
		browseLoading := ui.NewSignal(false)
		browseErr := ui.NewSignal("")
		checkedEntries := ui.NewSet[string]()

		dialogErr := ui.NewSignal("")
		working := ui.NewSignal(false)

		prevDriveType := initDriveType
		modeOverridden := req.edit
		selectiveOverridden := req.edit
		var pinnedTop pinnedSharedFolder

		disposed := false
		isCurrentDialog := func() bool {
			return !disposed && modal.Peek() == req
		}
		ui.OnCleanup(func() {
			disposed = true
		})

		applySpaceChange := func(nextSpace remoteSpaceRef) {
			nextDT := strings.TrimSpace(nextSpace.DriveType)
			res := applySpaceSelectionDefaults(spaceSelectionInput{
				PrevDriveType:       prevDriveType,
				NextDriveType:       nextDT,
				Mode:                mode.Peek(),
				SelectiveDefault:    selectiveDefault.Peek(),
				ModeOverridden:      modeOverridden,
				SelectiveOverridden: selectiveOverridden,
			})
			prevDriveType = nextDT
			spaceKey.Set(nextSpace.key())
			mode.Set(res.Mode)
			selectiveDefault.Set(res.SelectiveDefault)
		}

		loadSeq := 0
		resetBrowserAndPinState := func() {
			loadSeq++
			pinnedTop = pinnedSharedFolder{}
			pinnedLabel.Set("")
			checkedEntries.Clear()
			browsePath.Set("")
			browseEntries.Set(nil)
			browseErr.Set("")
			browseLoading.Set(false)
		}

		drivesSeq := 0
		loadDrives := func(c *ui.Context, accID, siteID string) {
			if vs.client == nil || accID == "" {
				return
			}
			drivesSeq++
			seq := drivesSeq
			drivesLoading.Set(true)
			drivesErr.Set("")
			go func() {
				res, err := vs.client.ListRemoteDrives(context.Background(), ipc.RemoteListDrivesParams{
					AccountID: accID,
					SiteID:    siteID,
				})
				c.Post(func() {
					if !isCurrentDialog() || seq != drivesSeq || accountID.Peek() != accID {
						return
					}
					drivesLoading.Set(false)
					if err != nil {
						drivesErr.Set(err.Error())
						drives.Set(nil)
						return
					}
					drives.Set(res)
					if siteID != "" {
						resetBrowserAndPinState()
						if len(res) > 0 {
							first := remoteSpaceRef{DriveID: res[0].ID, DriveType: res[0].DriveType, RootID: res[0].RootID}
							applySpaceChange(first)
							return
						}
						applySpaceChange(remoteSpaceRef{})
						return
					}
					if !req.edit && spaceKey.Peek() == (remoteSpaceRef{}).key() {
						for _, d := range res {
							if d.IsDefault {
								defRef := remoteSpaceRef{DriveID: d.ID, DriveType: d.DriveType, RootID: d.RootID}
								if defRef.key() != spaceKey.Peek() {
									applySpaceChange(defRef)
								}
								break
							}
						}
					}
				})
			}()
		}

		sitesSeq := 0
		searchSites := func(c *ui.Context) {
			if vs.client == nil {
				return
			}
			accID := accountID.Peek()
			q := strings.TrimSpace(siteQuery.Peek())
			if accID == "" || q == "" {
				return
			}
			sitesSeq++
			seq := sitesSeq
			sitesLoading.Set(true)
			sitesErr.Set("")
			hasSearchedSites.Set(false)
			go func() {
				res, err := vs.client.SearchRemoteSites(context.Background(), ipc.RemoteSearchSitesParams{
					AccountID: accID,
					Query:     q,
				})
				c.Post(func() {
					if !isCurrentDialog() || seq != sitesSeq || accountID.Peek() != accID {
						return
					}
					sitesLoading.Set(false)
					if err != nil {
						sitesErr.Set(err.Error())
						siteResults.Set(nil)
						return
					}
					hasSearchedSites.Set(true)
					siteResults.Set(res)
				})
			}()
		}

		loadRemoteEntries := func(c *ui.Context, targetPath string) {
			if vs.client == nil {
				return
			}
			accID := accountID.Peek()
			if accID == "" {
				browseErr.Set(tr("mapping_dialog.err_select_account"))
				return
			}
			loadSeq++
			seq := loadSeq
			expectedSpaceKey := spaceKey.Peek()
			targetPath = cleanRemoteRelPath(targetPath)
			browsePath.Set(targetPath)
			browseLoading.Set(true)
			browseErr.Set("")
			curSpace := parseRemoteSpaceKey(expectedSpaceKey)
			go func() {
				entries, err := vs.client.ListRemoteTree(context.Background(), ipc.RemoteListTreeParams{
					AccountID:       accID,
					RemoteDriveID:   curSpace.DriveID,
					RemoteDriveType: curSpace.DriveType,
					RemoteRootID:    curSpace.RootID,
					Path:            targetPath,
					Recursive:       false,
				})
				c.Post(func() {
					if !isCurrentDialog() || seq != loadSeq || accountID.Peek() != accID || spaceKey.Peek() != expectedSpaceKey {
						return
					}
					browseLoading.Set(false)
					if err != nil {
						browseErr.Set(err.Error())
						browseEntries.Set(nil)
						return
					}
					sorted := slices.Clone(entries)
					slices.SortFunc(sorted, func(a, b ipc.RemoteTreeEntry) int {
						if a.IsDir != b.IsDir {
							if a.IsDir {
								return -1
							}
							return 1
						}
						return strings.Compare(strings.ToLower(a.RelPath), strings.ToLower(b.RelPath))
					})
					browseEntries.Set(sorted)
				})
			}()
		}

		ui.WatchFunc(func() string {
			return accountID.Get()
		}, func(accID, prevAccID string) {
			if prevAccID != "" && accID != prevAccID {
				sitesSeq++
				siteSearchOpen.Set(false)
				siteQuery.Set("")
				siteResults.Set(nil)
				sitesLoading.Set(false)
				sitesErr.Set("")
				hasSearchedSites.Set(false)
				activeSiteID.Set("")
				activeSiteName.Set("")
				drives.Set(nil)
				drivesErr.Set("")
				resetBrowserAndPinState()
				browserOpen.Set(false)
				applySpaceChange(remoteSpaceRef{})
			}
			if accID != "" {
				loadDrives(ui.Current(), accID, "")
			}
		}, nil)

		accountProvider := func() string {
			accID := accountID.Get()
			if a, ok := findAccount(vs.snapshot.Get(), accID); ok {
				return normalizeUIProvider(a.Provider)
			}
			return ""
		}

		spaceOptions := func() []string {
			list := drives.Get()
			cur := spaceKey.Get()
			keys := make([]string, 0, len(list)+1)
			seen := false
			for _, d := range list {
				k := (remoteSpaceRef{DriveID: d.ID, DriveType: d.DriveType, RootID: d.RootID}).key()
				if k == cur {
					seen = true
				}
				keys = append(keys, k)
			}
			if !seen {
				keys = append([]string{cur}, keys...)
			}
			return keys
		}

		spaceOptionName := func(k string) string {
			for _, d := range drives.Get() {
				if (remoteSpaceRef{DriveID: d.ID, DriveType: d.DriveType, RootID: d.RootID}).key() == k {
					return formatRemoteDriveLabel(d)
				}
			}
			ref := parseRemoteSpaceKey(k)
			pLabel := pinnedLabel.Get()
			if ref.DriveID == "" && ref.DriveType == "" && ref.RootID == "" {
				return tr("drive_type.default")
			}
			return formatRemoteDriveLabel(ipc.RemoteDriveInfo{
				ID:        ref.DriveID,
				DriveType: ref.DriveType,
				RootID:    ref.RootID,
				Name:      pLabel,
			})
		}

		selectedDriveInfo := func() (ipc.RemoteDriveInfo, bool) {
			cur := spaceKey.Get()
			for _, d := range drives.Get() {
				if (remoteSpaceRef{DriveID: d.ID, DriveType: d.DriveType, RootID: d.RootID}).key() == cur {
					return d, true
				}
			}
			return ipc.RemoteDriveInfo{}, false
		}

		drillIntoFolder := func(e ipc.RemoteTreeEntry) {
			curSpace := parseRemoteSpaceKey(spaceKey.Peek())
			if strings.EqualFold(curSpace.DriveType, "shared_with_me") && curSpace.RootID == "" &&
				cleanRemoteRelPath(browsePath.Peek()) == "" &&
				(e.DriveType != "" || e.RootID != "" || e.DriveID != "") {
				pinnedTop = pinnedSharedFolder{
					TopRelPath: cleanRemoteRelPath(e.RelPath),
					DriveID:    e.DriveID,
					DriveType:  e.DriveType,
					RootID:     e.RootID,
				}
			}
			loadRemoteEntries(ui.Current(), e.RelPath)
		}

		showOptInBrowser := func() bool {
			return !req.edit && selectiveDefault.Get() == "exclude"
		}

		ui.Text(func() string { return tr(titleKey) }).Style(sectionTitleStyle, s.FontSize(15))

		ui.Show(func() bool {
			return dialogErr.Get() != ""
		}, func() {
			ui.Row().Style(bannerErrStyle).Children(func() {
				ui.Text(func() string { return dialogErr.Get() }).Style(errorTextStyle, s.Grow(1), s.MinWidth(0))
			})
		})

		ui.ScrollView().Style(s.MaxHeight(580)).Children(func() {
			ui.Column().Style(s.Gap(10), s.PaddingRight(4)).Children(func() {
				ui.Column().Style(fieldGroupStyle).Children(func() {
					ui.Text(func() string { return tr("mapping_dialog.account") }).Style(fieldLabelStyle)
					ui.SelectNamed(accountID, func() []string {
						accs := vs.snapshot.Get().Accounts
						ids := make([]string, 0, len(accs))
						for _, a := range accs {
							ids = append(ids, a.ID)
						}
						return ids
					}, func(id string) string {
						return accountDisplayName(vs.snapshot.Get(), id)
					}).Label(func() string { return tr("mapping_dialog.account") }).Disabled(req.edit)
				})

				ui.Column().Style(fieldGroupStyle).Children(func() {
					ui.Row().Style(rowCenterStyle).Children(func() {
						ui.Text(func() string { return tr("mapping_dialog.space") }).Style(fieldLabelStyle)
						ui.Spacer()
						ui.Show(drivesLoading.Get, func() {
							ui.Text(func() string { return tr("mapping_dialog.loading_spaces") }).Style(smallMutedStyle)
						})
						ui.Button(func() string { return tr("mapping_dialog.reload_spaces") }).Disabled(func() bool {
							return vs.client == nil || drivesLoading.Get() || accountID.Get() == ""
						}).OnClick(func() {
							loadDrives(ui.Current(), accountID.Peek(), activeSiteID.Peek())
						})
					})
					ui.SelectNamed(spaceKey, spaceOptions, spaceOptionName).Label(func() string { return tr("mapping_dialog.space") }).OnChange(func() {
						nextSpace := parseRemoteSpaceKey(spaceKey.Peek())
						resetBrowserAndPinState()
						applySpaceChange(nextSpace)
						if browserOpen.Peek() {
							loadRemoteEntries(ui.Current(), "")
						}
					})
					ui.Show(func() bool { return drivesErr.Get() != "" }, func() {
						ui.Text(func() string { return drivesErr.Get() }).Style(smallMutedStyle)
					})
					ui.Show(func() bool {
						d, ok := selectedDriveInfo()
						return ok && d.ReadOnly
					}, func() {
						ui.Text(func() string { return tr("mapping_dialog.readonly_hint") }).Style(smallMutedStyle)
					})
				})

				ui.Show(func() bool {
					return accountProvider() == "onedrive"
				}, func() {
					ui.Column().Style(fieldGroupStyle).Children(func() {
						ui.Row().Style(rowCenterStyle, s.Wrap(true)).Children(func() {
							ui.Button(func() string {
								if siteSearchOpen.Get() {
									return tr("mapping_dialog.hide_sharepoint")
								}
								return tr("mapping_dialog.search_sharepoint")
							}).OnClick(func() {
								siteSearchOpen.Set(!siteSearchOpen.Peek())
							})
							ui.Show(func() bool { return activeSiteID.Get() != "" }, func() {
								ui.Text(func() string {
									return trf("mapping_dialog.active_site", map[string]any{"name": activeSiteName.Get()})
								}).Style(badgePillStyle)
								ui.Button(func() string { return tr("mapping_dialog.clear_site") }).OnClick(func() {
									resetBrowserAndPinState()
									activeSiteID.Set("")
									activeSiteName.Set("")
									applySpaceChange(remoteSpaceRef{})
									loadDrives(ui.Current(), accountID.Peek(), "")
								})
							})
						})
						ui.Show(siteSearchOpen.Get, func() {
							ui.Column().Style(subPanelStyle).Children(func() {
								ui.Row().Style(rowCenterStyle).Children(func() {
									ui.TextInput(siteQuery).Label(func() string { return tr("mapping_dialog.site_query_label") }).Placeholder(func() string { return tr("mapping_dialog.site_query_placeholder") }).Style(s.Grow(1), s.MinWidth(0)).OnChange(func() {
										hasSearchedSites.Set(false)
									})
									ui.Button(func() string { return tr("mapping_dialog.search_sites_btn") }).Disabled(func() bool {
										return vs.client == nil || sitesLoading.Get() || strings.TrimSpace(siteQuery.Get()) == ""
									}).OnClick(func() {
										searchSites(ui.Current())
									})
								})
								ui.Show(func() bool { return sitesErr.Get() != "" }, func() {
									ui.Text(func() string { return sitesErr.Get() }).Style(errorTextStyle)
								})
								ui.Show(sitesLoading.Get, func() {
									ui.Text(func() string { return tr("mapping_dialog.searching_sites") }).Style(smallMutedStyle)
								}, func() {
									ui.Show(func() bool { return len(siteResults.Get()) > 0 }, func() {
										ui.Column().Style(s.Gap(4)).Children(func() {
											ui.For(siteResults.Get, func(site ipc.RemoteSiteInfo) string {
												return site.ID
											}, func(site ipc.RemoteSiteInfo) {
												ui.Button(site.Name).Style(s.Justify(s.Start)).OnClick(func() {
													resetBrowserAndPinState()
													activeSiteID.Set(site.ID)
													activeSiteName.Set(site.Name)
													siteSearchOpen.Set(false)
													loadDrives(ui.Current(), accountID.Peek(), site.ID)
												})
											})
										})
									}, func() {
										ui.Show(func() bool { return hasSearchedSites.Get() && sitesErr.Get() == "" }, func() {
											ui.Text(func() string { return tr("mapping_dialog.no_sites") }).Style(smallMutedStyle)
										})
									})
								})
							})
						})
					})
				})

				ui.Column().Style(fieldGroupStyle).Children(func() {
					ui.Text(func() string { return tr("mapping_dialog.local_dir") }).Style(fieldLabelStyle)
					ui.Row().Style(rowCenterStyle).Children(func() {
						ui.TextInput(localRoot).Label(func() string { return tr("mapping_dialog.local_dir") }).Placeholder(func() string { return tr("mapping_dialog.local_placeholder") }).Style(s.Grow(1), s.MinWidth(0))
						ui.Button(func() string { return tr("action.browse") }).OnClick(func() {
							vs.pickDir(ui.Current(), tr("mapping_dialog.select_local_title"), func(chosen string) {
								if !isCurrentDialog() {
									return
								}
								localRoot.Set(chosen)
							})
						})
					})
				})

				ui.Column().Style(fieldGroupStyle).Children(func() {
					ui.Text(func() string { return tr("mapping_dialog.remote_dir") }).Style(fieldLabelStyle)
					ui.Row().Style(rowCenterStyle).Children(func() {
						ui.TextInput(remoteRoot).Label(func() string { return tr("mapping_dialog.remote_dir") }).Placeholder(func() string { return tr("mapping_dialog.remote_placeholder") }).Style(s.Grow(1), s.MinWidth(0))
						ui.Button(func() string { return tr("mapping_dialog.load_remote") }).OnClick(func() {
							browserOpen.Set(true)
							pinnedTop = pinnedSharedFolder{}
							loadRemoteEntries(ui.Current(), remoteRoot.Peek())
						})
					})
				})

				ui.Show(browserOpen.Get, func() {
					ui.Column().Style(subPanelStyle).Children(func() {
						ui.Row().Style(rowCenterStyle, s.Wrap(true)).Children(func() {
							ui.Text(func() string {
								return trf("mapping_dialog.remote_prefix", map[string]any{"path": browsePath.Get()})
							}).Style(smallMutedStyle, s.Grow(1), s.MinWidth(0))
							ui.Button(func() string { return tr("mapping_dialog.up") }).Disabled(func() bool {
								return browsePath.Get() == "" || browseLoading.Get()
							}).OnClick(func() {
								parent := parentRemoteRelPath(browsePath.Peek())
								if parent == "" {
									pinnedTop = pinnedSharedFolder{}
								}
								loadRemoteEntries(ui.Current(), parent)
							})
							ui.Show(func() bool {
								return !showOptInBrowser()
							}, func() {
								ui.Button(func() string { return tr("mapping_dialog.use_folder") }).OnClick(func() {
									curSpace := parseRemoteSpaceKey(spaceKey.Peek())
									target := resolveUseFolderTarget(curSpace, browsePath.Peek(), pinnedTop)
									if target.Space != curSpace {
										pinnedLabel.Set(cleanRemoteRelPath(pinnedTop.TopRelPath))
										prevDriveType = target.Space.DriveType
										spaceKey.Set(target.Space.key())
									}
									remoteRoot.Set(target.RemoteRoot)
									browserOpen.Set(false)
								})
							})
						})

						ui.Show(showOptInBrowser, func() {
							ui.Row().Style(rowCenterStyle, s.Wrap(true)).Children(func() {
								ui.Text(func() string { return tr("mapping_dialog.opt_in_hint") }).Style(smallMutedStyle, s.Grow(1), s.MinWidth(0))
								ui.Text(func() string {
									return trf("mapping_dialog.selected_count", map[string]any{"count": checkedEntries.Len()})
								}).Style(badgePillStyle)
								ui.Show(func() bool { return checkedEntries.Len() > 0 }, func() {
									ui.Button(func() string { return tr("action.clear") }).OnClick(func() {
										checkedEntries.Clear()
									})
								})
							})
						})

						ui.Show(func() bool {
							return browseErr.Get() != ""
						}, func() {
							ui.Text(func() string { return browseErr.Get() }).Style(errorTextStyle)
						})

						ui.Show(browseLoading.Get, func() {
							ui.Text(func() string { return tr("mapping_dialog.loading_folders") }).Style(smallMutedStyle)
						}, func() {
							ui.Show(func() bool {
								return len(browseEntries.Get()) > 0
							}, func() {
								ui.ScrollView().Style(s.MaxHeight(160)).Children(func() {
									ui.Column().Style(s.Gap(4)).Children(func() {
										ui.For(browseEntries.Get, func(e ipc.RemoteTreeEntry) string {
											return e.RelPath
										}, func(e ipc.RemoteTreeEntry) {
											name := path.Base(cleanRemoteRelPath(e.RelPath))
											tag := func() string {
												if e.IsDir {
													return tr("mapping_dialog.entry_folder_tag")
												}
												return trf("mapping_dialog.entry_file_tag", map[string]any{"size": formatBytes(e.Size)})
											}
											ui.Show(showOptInBrowser, func() {
												checked := ui.NewSignal(checkedEntries.PeekHas(e.RelPath))
												ui.Watch(func() bool {
													return checkedEntries.Has(e.RelPath)
												}, func(v, _ bool) {
													checked.Set(v)
												})
												ui.Row().Style(rowCenterStyle).Children(func() {
													ui.Checkbox(checked, name).Label(func() string {
														return trf("mapping_dialog.select_entry", map[string]any{"path": e.RelPath})
													}).Style(s.Grow(1), s.MinWidth(0)).OnChange(func() {
														checkedEntries.Set(e.RelPath, checked.Peek())
													})
													ui.Text(tag).Style(smallMutedStyle)
													if e.ReadOnly {
														ui.Text(func() string { return tr("mapping_dialog.drive_readonly") }).Style(badgePillStyle)
													}
													if e.IsDir {
														ui.Button(func() string { return tr("mapping_dialog.open_btn") }).Label(func() string {
															return trf("mapping_dialog.open_folder", map[string]any{"path": e.RelPath})
														}).OnClick(func() {
															drillIntoFolder(e)
														})
													}
												})
											}, func() {
												if e.IsDir {
													ui.Row().Style(rowCenterStyle).Children(func() {
														ui.Button(name).Label(func() string {
															return trf("mapping_dialog.open_folder", map[string]any{"path": e.RelPath})
														}).Style(s.Grow(1), s.MinWidth(0), s.Justify(s.Start)).OnClick(func() {
															drillIntoFolder(e)
														})
														ui.Text(tag).Style(smallMutedStyle)
														if e.ReadOnly {
															ui.Text(func() string { return tr("mapping_dialog.drive_readonly") }).Style(badgePillStyle)
														}
													})
												} else {
													ui.Row().Style(rowCenterStyle, s.Padding(4, 8)).Children(func() {
														ui.Text(name).Style(bodyStyle, s.Grow(1), s.MinWidth(0))
														ui.Text(tag).Style(smallMutedStyle)
														if e.ReadOnly {
															ui.Text(func() string { return tr("mapping_dialog.drive_readonly") }).Style(badgePillStyle)
														}
													})
												}
											})
										})
									})
								})
							}, func() {
								ui.Text(func() string { return tr("mapping_dialog.no_subfolders") }).Style(smallMutedStyle)
							})
						})
					})
				})

				ui.Row().Style(rowStyle).Children(func() {
					ui.Column().Style(fieldGroupStyle, s.Grow(1), s.MinWidth(0)).Children(func() {
						ui.Text(func() string { return tr("mapping_dialog.mode") }).Style(fieldLabelStyle)
						ui.SelectNamed(mode, mappingModes, friendlyMode).Label(func() string { return tr("mapping_dialog.mode") }).OnChange(func() {
							modeOverridden = true
						})
					})
					ui.Column().Style(fieldGroupStyle, s.Grow(1), s.MinWidth(0)).Children(func() {
						ui.Text(func() string { return tr("mapping_dialog.selective_default") }).Style(fieldLabelStyle)
						ui.SelectNamed(selectiveDefault, selectiveDefaults, friendlySelectiveDefault).Label(func() string { return tr("mapping_dialog.selective_default") }).OnChange(func() {
							selectiveOverridden = true
						})
					})
				})

				ui.Show(func() bool {
					return mode.Get() == "backup"
				}, func() {
					ui.Checkbox(backupDeleteRemote, tr("mappings.backup_delete_remote"))
				})

				ui.Show(func() bool {
					return mode.Get() == "download"
				}, func() {
					ui.Column().Style(s.Gap(2)).Children(func() {
						ui.Checkbox(downloadDeleteLocal, tr("mappings.download_delete_local"))
						ui.Text(func() string { return tr("mapping_dialog.download_delete_local_hint") }).Style(smallMutedStyle)
					})
				})

				ui.Row().Style(rowStyle).Children(func() {
					ui.Column().Style(fieldGroupStyle, s.Grow(1), s.MinWidth(0)).Children(func() {
						ui.Text(func() string { return tr("mapping_dialog.conflict_policy") }).Style(fieldLabelStyle)
						ui.SelectNamed(conflictPolicy, conflictPolicies, friendlyPolicy).Label(func() string { return tr("mapping_dialog.conflict_policy") })
					})
					ui.Column().Style(fieldGroupStyle, s.Grow(1), s.MinWidth(0)).Children(func() {
						ui.Text(func() string { return tr("mapping_dialog.poll_interval") }).Style(fieldLabelStyle)
						ui.TextInput(pollIntervalStr).Label(func() string { return tr("mapping_dialog.poll_interval") }).Placeholder(func() string { return tr("mapping_dialog.poll_placeholder") })
					})
				})
			})
		})

		ui.Row().Style(rowCenterStyle, s.Justify(s.End)).Children(func() {
			ui.Button(func() string { return tr("action.cancel") }).OnClick(func() {
				modal.Set(nil)
			})
			submitKey := "mapping_dialog.create"
			if req.edit {
				submitKey = "mapping_dialog.save"
			}
			ui.PrimaryButton(func() string { return tr(submitKey) }).Disabled(func() bool {
				return vs.client == nil || working.Get()
			}).OnClick(func() {
				if vs.client == nil {
					return
				}
				accID := strings.TrimSpace(accountID.Peek())
				curSpace := parseRemoteSpaceKey(spaceKey.Peek())
				local := strings.TrimSpace(localRoot.Peek())
				remote := strings.TrimSpace(remoteRoot.Peek())
				md := mode.Peek()
				delRemote := md == "backup" && backupDeleteRemote.Peek()
				delLocal := md == "download" && downloadDeleteLocal.Peek()
				selDef := selectiveDefault.Peek()
				if selDef == "" {
					selDef = "include"
				}
				policy := conflictPolicy.Peek()
				pollRaw := strings.TrimSpace(pollIntervalStr.Peek())
				pollSec := 0
				if pollRaw != "" {
					v, err := strconv.Atoi(pollRaw)
					if err != nil || v < 0 {
						dialogErr.Set(tr("mapping_dialog.err_poll_invalid"))
						return
					}
					pollSec = v
				}
				if accID == "" {
					dialogErr.Set(tr("mapping_dialog.err_account_required"))
					return
				}
				if local == "" {
					dialogErr.Set(tr("mapping_dialog.err_local_required"))
					return
				}
				var initialRules []ipc.SelectiveRuleDTO
				if !req.edit && selDef == "exclude" {
					initialRules = buildInitialSelectiveRules(checkedEntries.PeekKeys(), remote)
				}

				c := ui.Current()
				dialogErr.Set("")
				working.Set(true)
				go func() {
					var err error
					if req.edit {
						_, err = vs.client.UpdateMapping(context.Background(), ipc.MappingUpdateParams{
							MappingID:           req.mapping.ID,
							LocalRoot:           &local,
							RemoteRoot:          &remote,
							RemoteDriveID:       &curSpace.DriveID,
							RemoteDriveType:     &curSpace.DriveType,
							RemoteRootID:        &curSpace.RootID,
							Mode:                &md,
							BackupDeleteRemote:  &delRemote,
							DownloadDeleteLocal: &delLocal,
							SelectiveDefault:    &selDef,
							ConflictPolicy:      &policy,
							PollIntervalSec:     &pollSec,
						})
					} else {
						_, err = vs.client.CreateMapping(context.Background(), ipc.MappingCreateParams{
							AccountID:             accID,
							RemoteDriveID:         curSpace.DriveID,
							RemoteDriveType:       curSpace.DriveType,
							RemoteRootID:          curSpace.RootID,
							LocalRoot:             local,
							RemoteRoot:            remote,
							Mode:                  md,
							BackupDeleteRemote:    delRemote,
							DownloadDeleteLocal:   delLocal,
							SelectiveDefault:      selDef,
							InitialSelectiveRules: initialRules,
							ConflictPolicy:        policy,
							PollIntervalSec:       pollSec,
						})
					}
					c.Post(func() {
						if !isCurrentDialog() {
							if err != nil {
								vs.setError(err.Error())
							} else if req.edit {
								vs.setInfo(tr("mapping_dialog.info_updated"))
							} else {
								vs.setInfo(tr("mapping_dialog.info_created"))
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
							vs.setInfo(tr("mapping_dialog.info_updated"))
						} else {
							vs.setInfo(tr("mapping_dialog.info_created"))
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
