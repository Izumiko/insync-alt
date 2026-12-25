package view

import (
	"context"
	"fmt"
	"runtime"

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
		{ID: "status", Label: "Disconnected", Disabled: true},
		mygo.Separator(),
		{
			ID:    "panel",
			Label: "Show Quick Panel",
			Click: func(*mygo.MenuItem, *mygo.Window) {
				if onShowPanel != nil {
					onShowPanel()
				}
			},
		},
		{
			ID:    "dashboard",
			Label: "Open Dashboard",
			Click: func(*mygo.MenuItem, *mygo.Window) {
				if onOpenDashboard != nil {
					onOpenDashboard(TabOverview)
				}
			},
		},
		mygo.Separator(),
		{
			ID:    "toggle_pause",
			Label: "Pause All",
			Click: func(*mygo.MenuItem, *mygo.Window) {
				tc.togglePauseAll()
			},
		},
		{
			ID:       "conflicts",
			Label:    "Conflicts (0)",
			Disabled: true,
			Click: func(*mygo.MenuItem, *mygo.Window) {
				if onOpenDashboard != nil {
					onOpenDashboard(TabConflicts)
				}
			},
		},
		{
			ID:    "scan",
			Label: "Scan Now",
			Click: func(*mygo.MenuItem, *mygo.Window) {
				tc.runClientAction(func(ctx context.Context) error {
					return tc.vs.client.TriggerScan(ctx, "")
				})
			},
		},
		{
			ID:       "retry",
			Label:    "Retry Errors",
			Disabled: true,
			Click: func(*mygo.MenuItem, *mygo.Window) {
				tc.runClientAction(tc.vs.client.RetryAll)
			},
		},
		mygo.Separator(),
		{
			ID:    "quit",
			Label: "Quit UI (syncd keeps running)",
			Click: func(*mygo.MenuItem, *mygo.Window) {
				if onQuit != nil {
					onQuit()
				}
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
	if item := tc.menu.ItemByID("toggle_pause"); item != nil {
		if snap.Status.GlobalPaused {
			item.SetLabel("Resume All")
		} else {
			item.SetLabel("Pause All")
		}
		item.SetEnabled(connected)
	}
	if item := tc.menu.ItemByID("conflicts"); item != nil {
		item.SetLabel(fmt.Sprintf("Conflicts (%d)", pending))
		item.SetEnabled(pending > 0)
	}
	if item := tc.menu.ItemByID("scan"); item != nil {
		item.SetEnabled(connected)
	}
	if item := tc.menu.ItemByID("retry"); item != nil {
		item.SetEnabled(connected && (state == "degraded" || state == "offline"))
	}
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
		return fmt.Sprintf("insync-alt — %s (%s)", friendly, formatConflictsLabel(pending))
	}
	return fmt.Sprintf("insync-alt — %s", friendly)
}
