package view

import (
	"context"
	"errors"
	"runtime"
	"sync/atomic"

	"github.com/egoist/mygo"

	"insync-alt/internal/ui/ipcclient"
)

type trayController struct {
	tray             *mygo.Tray
	menu             *mygo.Menu
	flyout           *mygo.Window
	vs               *viewState
	lastState        string
	lastHasConflicts bool
	lastTip          string
	quitAllPending   atomic.Bool
}

func newTrayController(
	vs *viewState,
	onShowPanel func(),
	onOpenDashboard func(int),
	onQuit func(),
) (*trayController, error) {
	tc := &trayController{vs: vs}
	tc.menu = newTrayMenu(tc, onShowPanel, onOpenDashboard, onQuit)

	var initialSnap ipcclient.Snapshot
	if vs.client != nil {
		initialSnap = vs.client.Snapshot()
	}
	initState := effectiveState(initialSnap)
	initPending := initialSnap.PendingConflictCount()
	initTip := formatTrayToolTip(initialSnap)

	tray, err := mygo.NewTray(mygo.TrayOptions{
		Icon:           StateIconPNG(initState, initPending),
		IconIsTemplate: false,
		ToolTip:        initTip,
	})
	if err != nil {
		return nil, err
	}
	tc.tray = tray
	tc.lastState = initState
	tc.lastHasConflicts = initPending > 0
	tc.lastTip = initTip

	if runtime.GOOS == "linux" {
		// Linux StatusNotifierItem panels may report no icon bounds or open the menu directly.
		tc.tray.SetMenu(tc.menu)
		tc.tray.OnClick(tc.toggleFlyout)
	} else {
		// Leave TrayOptions.Menu unset on Windows/macOS so primary clicks toggle the flyout.
		tc.tray.OnClick(tc.toggleFlyout)
		tc.tray.OnRightClick(func() {
			if tc.flyout != nil {
				tc.flyout.Hide()
			}
			tc.tray.SetMenu(tc.menu)
			defer tc.tray.SetMenu(nil)
			tc.tray.PopUpMenu()
		})
	}

	tc.sync(initialSnap)
	return tc, nil
}

func (tc *trayController) attachFlyout(w *mygo.Window) {
	tc.flyout = w
}

func (tc *trayController) toggleFlyout() {
	if tc.flyout == nil {
		return
	}
	if tc.flyout.IsVisible() {
		tc.flyout.Hide()
		return
	}
	tc.flyout.Show()
	tc.flyout.Focus()
}

func (tc *trayController) togglePauseAll() {
	if tc.vs.client == nil {
		return
	}
	paused := tc.vs.client.Snapshot().Status.GlobalPaused
	if paused {
		tc.runClientAction(tc.vs.client.ResumeAll)
		return
	}
	tc.runClientAction(tc.vs.client.PauseAll)
}

func (tc *trayController) runClientAction(fn func(context.Context) error) {
	if tc.vs.client == nil || fn == nil {
		return
	}
	go func() {
		if err := fn(context.Background()); err != nil && tc.vs.mainWin != nil {
			errMsg := err.Error()
			tc.vs.mainWin.Update(func() {
				tc.vs.setError(errMsg)
			})
		}
	}()
}

func newTrayMenu(
	tc *trayController,
	onShowPanel func(),
	onOpenDashboard func(int),
	onQuit func(),
) *mygo.Menu {
	return mygo.NewMenu([]*mygo.MenuItem{
		{ID: "status", Label: tr("state.disconnected"), Disabled: true},
		mygo.Separator(),
		{
			ID:    "panel",
			Label: tr("tray.show_panel"),
			Click: func(*mygo.MenuItem, *mygo.Window) {
				if onShowPanel != nil {
					onShowPanel()
				}
			},
		},
		{
			ID:    "dashboard",
			Label: tr("tray.open_dashboard"),
			Click: func(*mygo.MenuItem, *mygo.Window) {
				if onOpenDashboard != nil {
					onOpenDashboard(TabOverview)
				}
			},
		},
		mygo.Separator(),
		{
			ID:    "toggle_pause",
			Label: tr("action.pause_all"),
			Click: func(*mygo.MenuItem, *mygo.Window) {
				tc.togglePauseAll()
			},
		},
		{
			ID:       "conflicts",
			Label:    trf("tray.conflicts", map[string]any{"count": 0}),
			Disabled: true,
			Click: func(*mygo.MenuItem, *mygo.Window) {
				if onOpenDashboard != nil {
					onOpenDashboard(TabConflicts)
				}
			},
		},
		{
			ID:    "scan",
			Label: tr("action.scan_now"),
			Click: func(*mygo.MenuItem, *mygo.Window) {
				tc.runClientAction(func(ctx context.Context) error {
					return tc.vs.client.TriggerScan(ctx, "")
				})
			},
		},
		{
			ID:       "retry",
			Label:    tr("action.retry_errors"),
			Disabled: true,
			Click: func(*mygo.MenuItem, *mygo.Window) {
				tc.runClientAction(tc.vs.client.RetryAll)
			},
		},
		mygo.Separator(),
		{
			ID:    "language",
			Label: tr("tray.switch_language"),
			Click: func(*mygo.MenuItem, *mygo.Window) {
				if tc.vs != nil {
					tc.vs.switchLocale()
				}
			},
		},
		{
			ID:    "quit",
			Label: tr("tray.quit"),
			Click: func(*mygo.MenuItem, *mygo.Window) {
				if onQuit != nil {
					onQuit()
				}
			},
		},
		{
			ID:       "quit_all",
			Label:    tr("tray.quit_all"),
			Disabled: true,
			Click: func(*mygo.MenuItem, *mygo.Window) {
				tc.confirmAndQuitAll(onQuit)
			},
		},
	})
}

func (tc *trayController) sync(snap ipcclient.Snapshot) {
	if tc.tray != nil {
		state := effectiveState(snap)
		pending := snap.PendingConflictCount()
		hasConflicts := pending > 0

		if state != tc.lastState || hasConflicts != tc.lastHasConflicts {
			if err := tc.tray.SetIcon(StateIconPNG(state, pending), false); err == nil {
				tc.lastState = state
				tc.lastHasConflicts = hasConflicts
			}
		}

		if tip := formatTrayToolTip(snap); tip != tc.lastTip {
			tc.tray.SetToolTip(tip)
			tc.lastTip = tip
		}
	}
	tc.syncMenu(snap)
}

func (tc *trayController) syncMenu(snap ipcclient.Snapshot) {
	if tc.menu == nil {
		return
	}
	state := effectiveState(snap)
	pending := snap.PendingConflictCount()
	friendly := friendlyState(snap)
	connected := snap.Connected && tc.vs != nil && tc.vs.client != nil

	if item := tc.menu.ItemByID("status"); item != nil {
		item.SetLabel(friendly)
	}
	if item := tc.menu.ItemByID("panel"); item != nil {
		item.SetLabel(tr("tray.show_panel"))
	}
	if item := tc.menu.ItemByID("dashboard"); item != nil {
		item.SetLabel(tr("tray.open_dashboard"))
	}
	if item := tc.menu.ItemByID("toggle_pause"); item != nil {
		if snap.Status.GlobalPaused {
			item.SetLabel(tr("action.resume_all"))
		} else {
			item.SetLabel(tr("action.pause_all"))
		}
		item.SetEnabled(connected)
	}
	if item := tc.menu.ItemByID("conflicts"); item != nil {
		item.SetLabel(trf("tray.conflicts", map[string]any{"count": pending}))
		item.SetEnabled(pending > 0)
	}
	if item := tc.menu.ItemByID("scan"); item != nil {
		item.SetLabel(tr("action.scan_now"))
		item.SetEnabled(connected)
	}
	if item := tc.menu.ItemByID("retry"); item != nil {
		item.SetLabel(tr("action.retry_errors"))
		item.SetEnabled(connected && (state == "degraded" || state == "offline"))
	}
	if item := tc.menu.ItemByID("language"); item != nil {
		item.SetLabel(tr("tray.switch_language"))
	}
	if item := tc.menu.ItemByID("quit"); item != nil {
		item.SetLabel(tr("tray.quit"))
	}
	if item := tc.menu.ItemByID("quit_all"); item != nil {
		item.SetLabel(tr("tray.quit_all"))
		item.SetEnabled(connected)
	}
}

func (tc *trayController) confirmAndQuitAll(onQuit func()) {
	if tc.vs == nil || tc.vs.client == nil {
		return
	}
	if !tc.quitAllPending.CompareAndSwap(false, true) {
		return
	}
	if tc.flyout != nil {
		tc.flyout.Hide()
	}

	var parent *mygo.Window
	if tc.vs.mainWin != nil && tc.vs.mainWin.IsVisible() {
		parent = tc.vs.mainWin
	}
	title := tr("app.name")
	message := tr("tray.confirm_quit_all.title")
	detail := tr("tray.confirm_quit_all.body")
	confirmLabel := tr("tray.confirm_quit_all.confirm")
	cancelLabel := tr("action.cancel")
	confirmFn := tc.vs.opts.ConfirmQuitAll
	if confirmFn == nil {
		confirmFn = defaultConfirmQuitAll
	}

	go func() {
		defer tc.quitAllPending.Store(false)

		confirmed, err := confirmFn(parent, title, message, detail, confirmLabel, cancelLabel)
		if err != nil {
			tc.reportError(err.Error())
			return
		}
		if !confirmed {
			return
		}

		if _, err := tc.vs.client.ShutdownDaemon(context.Background()); err != nil && !errors.Is(err, ipcclient.ErrDisconnected) {
			tc.reportError(err.Error())
			return
		}
		if onQuit != nil {
			onQuit()
		}
	}()
}

func defaultConfirmQuitAll(parent *mygo.Window, title, message, detail, confirmLabel, cancelLabel string) (bool, error) {
	res, err := mygo.Dialog.Message(mygo.MessageOptions{
		Parent:             parent,
		Type:               mygo.MessageWarning,
		Title:              title,
		Message:            message,
		Detail:             detail,
		Buttons:            []string{confirmLabel, cancelLabel},
		DefaultButton:      1,
		CancelButton:       1,
		DestructiveButtons: []int{0},
	})
	if err != nil {
		return false, err
	}
	return res.Button == 0, nil
}

func (tc *trayController) reportError(errMsg string) {
	if tc.vs == nil || tc.vs.mainWin == nil {
		return
	}
	tc.vs.mainWin.Update(func() {
		tc.vs.setError(errMsg)
		if !tc.vs.mainWin.IsVisible() {
			tc.vs.mainWin.Show()
		}
		tc.vs.mainWin.Focus()
	})
}

func (tc *trayController) destroy() {
	if tc.tray != nil {
		tc.tray.Destroy()
	}
}

func formatTrayToolTip(snap ipcclient.Snapshot) string {
	friendly := friendlyState(snap)
	pending := snap.PendingConflictCount()
	if pending > 0 {
		return trf("tray.tooltip_conflicts", map[string]any{
			"state":     friendly,
			"conflicts": formatConflictsLabel(pending),
		})
	}
	return trf("tray.tooltip", map[string]any{
		"state": friendly,
	})
}
