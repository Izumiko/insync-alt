package view

import (
	"context"
	"fmt"
	"math"
	"strings"

	"github.com/egoist/mygo"
	"github.com/egoist/mygo/ui"

	"insync-alt/internal/ui/ipcclient"
	"insync-alt/pkg/ipc"
)

const (
	TabOverview  = 0
	TabAccounts  = 1
	TabRules     = 2
	TabConflicts = 3
)

// Options configures the native desktop UI.
type Options struct {
	Version         string
	Client          *ipcclient.Client
	PickDirectory   func(parent *mygo.Window, title string) (string, error)
	OpenExternal    func(url string) error
	ConfirmQuitAll  func(parent *mygo.Window, title, message, detail, confirmLabel, cancelLabel string) (bool, error)
	OnQuit          func()
	OnOpenDashboard func(tab int)
	SetLocale       func(tag string)
	InitialTheme    string
	SetTheme        func(mode string)
}

type viewState struct {
	client     *ipcclient.Client
	opts       Options
	mainWin    *mygo.Window
	snapshot   *ui.Signal[ipcclient.Snapshot]
	activeTab  *ui.Signal[int]
	themeMode  *ui.Signal[string]
	bannerErr  *ui.Signal[string]
	bannerInfo *ui.Signal[string]
	busy       *ui.Signal[bool]
}

func newViewState(client *ipcclient.Client, opts Options) *viewState {
	var initial ipcclient.Snapshot
	if client != nil {
		initial = client.Snapshot()
	}
	return &viewState{
		client:     client,
		opts:       opts,
		snapshot:   ui.NewSignalFunc(initial, nil),
		activeTab:  ui.NewSignal(TabOverview),
		themeMode:  ui.NewSignal(normalizeThemeMode(opts.InitialTheme)),
		bannerErr:  ui.NewSignal(""),
		bannerInfo: ui.NewSignal(""),
		busy:       ui.NewSignal(false),
	}
}

func (vs *viewState) applySnapshot(snap ipcclient.Snapshot) {
	vs.snapshot.Set(snap.Clone())
}

func (vs *viewState) setError(msg string) {
	msg = strings.TrimSpace(msg)
	vs.bannerErr.Set(msg)
	if msg != "" {
		vs.bannerInfo.Set("")
	}
}

func (vs *viewState) setInfo(msg string) {
	msg = strings.TrimSpace(msg)
	vs.bannerInfo.Set(msg)
	if msg != "" {
		vs.bannerErr.Set("")
	}
}

func (vs *viewState) clearBanners() {
	vs.bannerErr.Set("")
	vs.bannerInfo.Set("")
}

func (vs *viewState) runAsync(c *ui.Context, fn func(context.Context) error, onOK func()) {
	if fn == nil {
		return
	}
	vs.busy.Set(true)
	vs.clearBanners()
	go func() {
		err := fn(context.Background())
		apply := func() {
			vs.busy.Set(false)
			if err != nil {
				vs.setError(err.Error())
				return
			}
			if onOK != nil {
				onOK()
			}
		}
		if c != nil {
			c.Post(apply)
		} else if vs.mainWin != nil {
			vs.mainWin.Update(apply)
		}
	}()
}

func (vs *viewState) pickDir(c *ui.Context, title string, onPick func(string)) {
	picker := vs.opts.PickDirectory
	if picker == nil {
		picker = func(parent *mygo.Window, dialogTitle string) (string, error) {
			paths, err := mygo.Dialog.Open(mygo.OpenDialogOptions{
				Parent:    parent,
				Title:     dialogTitle,
				Directory: true,
			})
			if err != nil || len(paths) == 0 {
				return "", err
			}
			return paths[0], nil
		}
	}
	parent := vs.mainWin
	go func() {
		path, err := picker(parent, title)
		apply := func() {
			if err != nil {
				vs.setError(err.Error())
				return
			}
			if path != "" && onPick != nil {
				onPick(path)
			}
		}
		if c != nil {
			c.Post(apply)
		} else if vs.mainWin != nil {
			vs.mainWin.Update(apply)
		}
	}()
}

func (vs *viewState) openURL(c *ui.Context, rawURL string) {
	rawURL = strings.TrimSpace(rawURL)
	if rawURL == "" {
		return
	}
	opener := vs.opts.OpenExternal
	if opener == nil {
		opener = mygo.Shell.OpenExternal
	}
	go func() {
		err := opener(rawURL)
		if err == nil {
			return
		}
		apply := func() {
			vs.setError(err.Error())
		}
		if c != nil {
			c.Post(apply)
		} else if vs.mainWin != nil {
			vs.mainWin.Update(apply)
		}
	}()
}

func (vs *viewState) openDashboard(tab int) {
	vs.activeTab.Set(tab)
	if vs.opts.OnOpenDashboard != nil {
		vs.opts.OnOpenDashboard(tab)
	}
}

func (vs *viewState) switchLocale() {
	next := nextUILocale()
	if vs.opts.SetLocale != nil {
		vs.opts.SetLocale(next)
		return
	}
	mygo.App.SetLocale(next)
}

func (vs *viewState) setTheme(mode string) {
	norm := normalizeThemeMode(mode)
	vs.themeMode.Set(norm)
	if vs.opts.SetTheme != nil {
		vs.opts.SetTheme(norm)
		return
	}
	mygo.Theme.SetSource(mygo.ThemeSource(norm))
}

func effectiveState(snap ipcclient.Snapshot) string {
	if !snap.Connected {
		return "disconnected"
	}
	if st := strings.ToLower(strings.TrimSpace(snap.Status.State)); st != "" {
		return st
	}
	if snap.Status.GlobalPaused {
		return "paused"
	}
	return "idle"
}

func friendlyState(snap ipcclient.Snapshot) string {
	if !snap.Connected {
		if snap.Connecting {
			return tr("state.connecting")
		}
		return tr("state.disconnected")
	}
	switch effectiveState(snap) {
	case "idle":
		return tr("state.up_to_date")
	case "scanning":
		return tr("state.scanning")
	case "syncing":
		return tr("state.syncing")
	case "paused":
		return tr("state.paused")
	case "conflict":
		return tr("state.conflict")
	case "degraded":
		return tr("state.degraded")
	case "offline":
		return tr("state.offline")
	default:
		if st := strings.TrimSpace(snap.Status.State); st != "" {
			return st
		}
		return tr("state.up_to_date")
	}
}

func formatBytes(n int64) string {
	if n < 0 {
		n = 0
	}
	const unit = 1024
	if n < unit {
		return fmt.Sprintf("%d B", n)
	}
	val := float64(n)
	for _, suffix := range []string{"KB", "MB", "GB", "TB", "PB"} {
		val /= unit
		if val < unit || suffix == "PB" {
			return fmt.Sprintf("%.1f %s", val, suffix)
		}
	}
	return fmt.Sprintf("%d B", n)
}

func formatRate(bps float64) string {
	if bps <= 0 || math.IsNaN(bps) || math.IsInf(bps, 0) {
		return "0 B/s"
	}
	return formatBytes(int64(math.Round(bps))) + "/s"
}

func formatETA(sec float64) string {
	if sec <= 0 || math.IsNaN(sec) || math.IsInf(sec, 0) {
		return "—"
	}
	total := int64(math.Ceil(sec))
	if total < 60 {
		return fmt.Sprintf("%ds", total)
	}
	if total < 3600 {
		m := total / 60
		s := total % 60
		if s == 0 {
			return fmt.Sprintf("%dm", m)
		}
		return fmt.Sprintf("%dm %ds", m, s)
	}
	h := total / 3600
	m := (total % 3600) / 60
	if m == 0 {
		return fmt.Sprintf("%dh", h)
	}
	return fmt.Sprintf("%dh %dm", h, m)
}

func transferProgress(item ipc.TransferProgressItem) float64 {
	if item.TotalBytes <= 0 {
		return -1
	}
	ratio := float64(item.BytesTransferred) / float64(item.TotalBytes)
	if ratio < 0 {
		return 0
	}
	if ratio > 1 {
		return 1
	}
	return ratio
}

func transferKey(item ipc.TransferProgressItem) string {
	return item.MappingID + "\x00" + item.RelPath
}

func formatConflictsLabel(count int) string {
	return trf("conflicts.badge", map[string]any{"count": count})
}
