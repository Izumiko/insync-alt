package view

import (
	"embed"
	"fmt"
	"io/fs"
	"strings"

	"github.com/egoist/mygo/i18n"
	_ "github.com/egoist/mygo/locales/zh-Hans"
	s "github.com/egoist/mygo/style"
	"github.com/egoist/mygo/ui"
)

const (
	LocaleEn = "en"
	LocaleZh = "zh-Hans"
)

//go:embed locales/*.json
var localeFiles embed.FS

var uiCatalog = mustLoadUICatalog()

func mustLoadUICatalog() *i18n.Catalog {
	sub, err := fs.Sub(localeFiles, "locales")
	if err != nil {
		panic(fmt.Sprintf("view: embed locales sub: %v", err))
	}
	cat, err := i18n.NewCatalog(sub, LocaleEn)
	if err != nil {
		panic(fmt.Sprintf("view: load i18n catalog: %v", err))
	}
	i18n.Register(cat)
	return cat
}

func tr(key string) string {
	return uiCatalog.Say(key, nil)
}

func trf(key string, args map[string]any) string {
	return uiCatalog.Say(key, args)
}

func currentUILocale() string {
	if i18n.Base(i18n.Locale()) == "zh" {
		return LocaleZh
	}
	return LocaleEn
}

func nextUILocale() string {
	if currentUILocale() == LocaleZh {
		return LocaleEn
	}
	return LocaleZh
}

func friendlySyncStatus(raw string) string {
	st := strings.ToLower(strings.TrimSpace(raw))
	switch st {
	case "", "idle":
		return tr("status.idle")
	case "scanning":
		return tr("status.scanning")
	case "syncing":
		return tr("status.syncing")
	case "paused":
		return tr("status.paused")
	case "conflict":
		return tr("status.conflict")
	case "degraded":
		return tr("status.degraded")
	case "offline":
		return tr("status.offline")
	default:
		return raw
	}
}

func friendlyAccountStatus(raw string) string {
	st := strings.ToLower(strings.TrimSpace(raw))
	switch st {
	case "", "active":
		return tr("status.active")
	case "reauth_required":
		return tr("status.reauth_required")
	case "auth_required":
		return tr("status.auth_required")
	default:
		return raw
	}
}

func friendlyProvider(raw string) string {
	switch normalizeUIProvider(raw) {
	case "onedrive":
		return tr("provider.onedrive")
	case "gdrive":
		return tr("provider.gdrive")
	case "dropbox":
		return tr("provider.dropbox")
	case "webdav":
		return tr("provider.webdav")
	default:
		return raw
	}
}

func friendlyMode(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "two_way":
		return tr("mode.two_way")
	case "backup":
		return tr("mode.backup")
	case "download":
		return tr("mode.download")
	default:
		return raw
	}
}

func friendlyPolicy(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "inherit":
		return tr("policy.inherit")
	case "queue":
		return tr("policy.queue")
	case "auto_rename":
		return tr("policy.auto_rename")
	default:
		return raw
	}
}

func friendlyConflictStatus(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "pending":
		return tr("conflicts.status.pending")
	case "resolved":
		return tr("conflicts.status.resolved")
	case "all":
		return tr("conflicts.status.all")
	default:
		return raw
	}
}

func friendlyConflictResolution(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "keep_local":
		return tr("conflicts.resolution.keep_local")
	case "keep_remote":
		return tr("conflicts.resolution.keep_remote")
	case "keep_both":
		return tr("conflicts.resolution.keep_both")
	default:
		return raw
	}
}

func friendlyWebDAVVendor(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "":
		return tr("webdav.vendor.unchanged")
	case "other":
		return tr("webdav.vendor.other")
	case "nextcloud":
		return tr("webdav.vendor.nextcloud")
	case "owncloud":
		return tr("webdav.vendor.owncloud")
	case "sharepoint":
		return tr("webdav.vendor.sharepoint")
	default:
		return raw
	}
}

func friendlyProxyMode(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "direct":
		return tr("proxy.mode.direct")
	case "http":
		return tr("proxy.mode.http")
	case "socks5":
		return tr("proxy.mode.socks5")
	default:
		return raw
	}
}

func renderConfirmDialog(open *ui.Signal[bool], title func() string, message func() string, cancelLabel func() string, confirmLabel func() string, onConfirm func()) {
	ui.Dialog(open, func(panel ui.Element) {
		panel.Role(ui.RoleAlertDialog).Label(title).Style(s.MinWidth(320), s.MaxWidth(440), s.Gap(10))
		ui.Text(title).Style(s.FontWeight(s.Bold), s.FontSize(15))
		ui.Text(message).Style(s.TextColor(s.Palette.TextMuted))
		ui.Row().Style(s.Gap(8), s.Wrap(true), s.Justify(s.End), s.Padding(8, 0, 0, 0)).Children(func() {
			ui.Button(cancelLabel).OnClick(func() {
				open.Set(false)
			})
			ui.Button(confirmLabel).Style(s.TextColor(s.Palette.Danger)).OnClick(func() {
				open.Set(false)
				if onConfirm != nil {
					onConfirm()
				}
			})
		})
	})
}
