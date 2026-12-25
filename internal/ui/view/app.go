package view

import (
	"context"
	"errors"
	"os"
	"strings"

	"github.com/egoist/mygo"
	"github.com/egoist/mygo/ui"

	"insync-alt/internal/ui/ipcclient"
)

// Run executes the mygo desktop UI event loop with system tray, quick-panel flyout,
// and main dashboard window. Closing either window hides it instead of quitting, and
// regular "Quit UI" never sends daemon.shutdown; only confirming "Quit Completely" from
// the tray menu sends daemon.shutdown before quitting.
func Run(ctx context.Context, opts Options) error {
	if ctx == nil {
		ctx = context.Background()
	}
	quitFn := opts.OnQuit
	if quitFn == nil {
		quitFn = mygo.App.Quit
	}

	mygo.App.SetName("insync-alt")
	mygo.App.SetActivationPolicy(mygo.ActivationPolicyAccessory)

	configDir := defaultUIConfigDir()
	cfgStore := newUIConfigStore(configDir)
	cfg := loadUIConfigFromDir(configDir)

	if strings.TrimSpace(opts.InitialTheme) == "" && configDir != "" {
		opts.InitialTheme = cfg.Theme
	}
	opts.InitialTheme = normalizeThemeMode(opts.InitialTheme)
	if opts.SetTheme == nil {
		mygo.Theme.SetSource(mygo.ThemeSource(opts.InitialTheme))
	}

	// Latch mygo's internal fromEnv flag during startup so SetLocale never writes a
	// separate <PathUserData>/locale file; config.json owns both locale and theme.
	userEnvLocale := strings.TrimSpace(os.Getenv("MYGO_LOCALE")) != ""
	syntheticEnvLocale := false
	resetLocaleToSystem := false
	if opts.SetLocale == nil && !userEnvLocale {
		if cfg.Locale != "" {
			_ = os.Setenv("MYGO_LOCALE", cfg.Locale)
			syntheticEnvLocale = true
		} else {
			_ = os.Setenv("MYGO_LOCALE", LocaleEn)
			syntheticEnvLocale = true
			resetLocaleToSystem = true
		}
	}
	envCleaned := false
	cleanupSyntheticEnv := func() {
		if syntheticEnvLocale && !envCleaned {
			_ = os.Unsetenv("MYGO_LOCALE")
			envCleaned = true
		}
	}
	defer cleanupSyntheticEnv()

	var readyErr error
	mygo.App.WhenReady(func() {
		cleanupSyntheticEnv()
		if opts.SetLocale == nil {
			if resetLocaleToSystem {
				mygo.App.SetLocale("")
			}
			opts.SetLocale = func(tag string) {
				norm := normalizeLocalePreference(tag)
				mygo.App.SetLocale(norm)
				if !userEnvLocale && configDir != "" {
					_ = cfgStore.update(func(c *uiConfig) {
						c.Locale = norm
					})
				}
			}
		}
		if opts.SetTheme == nil {
			opts.SetTheme = func(mode string) {
				norm := normalizeThemeMode(mode)
				mygo.Theme.SetSource(mygo.ThemeSource(norm))
				if configDir != "" {
					_ = cfgStore.update(func(c *uiConfig) {
						c.Theme = norm
					})
				}
			}
		}
		vs := newViewState(opts.Client, opts)

		var (
			mainWin   *mygo.Window
			flyout    *mygo.Window
			tc        *trayController
			unsub     func()
			offLocale func()
		)

		showFlyout := func() {
			if flyout == nil {
				return
			}
			flyout.Show()
			flyout.Focus()
		}

		showDashboard := func(tab int) {
			vs.activeTab.Set(tab)
			if flyout != nil {
				flyout.Hide()
			}
			if mainWin != nil {
				mainWin.Show()
				mainWin.Focus()
			}
		}

		vs.opts.OnOpenDashboard = func(tab int) {
			if opts.OnOpenDashboard != nil {
				opts.OnOpenDashboard(tab)
			}
			showDashboard(tab)
		}

		var err error
		tc, err = newTrayController(vs, showFlyout, showDashboard, quitFn)
		if err != nil {
			readyErr = err
			mygo.App.Quit()
			return
		}

		mainWin = mygo.NewWindow(mygo.WindowOptions{
			Title:     "insync-alt",
			Width:     980,
			Height:    680,
			MinWidth:  720,
			MinHeight: 480,
			Hidden:    false,
			Content:   ui.View(mainView(vs)),
		})
		_ = mainWin.SetIcon(AppIconPNG())
		vs.mainWin = mainWin
		mainWin.OnClose(func(e *mygo.CloseEvent) {
			if !e.Quitting {
				e.PreventDefault()
				mainWin.Hide()
			}
		})

		flyout = mygo.NewFlyout(mygo.FlyoutOptions{
			Tray:      tc.tray,
			Placement: mygo.PlacementTop,
			Gap:       6,
			Width:     360,
			Height:    420,
			Hidden:    true,
			Focusable: true,
			Shadow:    true,
			Content:   ui.View(flyoutView(vs)),
		})
		flyout.OnClose(func(e *mygo.CloseEvent) {
			if !e.Quitting {
				e.PreventDefault()
				flyout.Hide()
			}
		})
		tc.attachFlyout(flyout)

		if opts.Client != nil {
			snap := opts.Client.Snapshot()
			vs.applySnapshot(snap)
			tc.sync(snap)
			unsub = opts.Client.Subscribe(func(next ipcclient.Snapshot) {
				mainWin.Update(func() {
					vs.applySnapshot(next)
					tc.sync(next)
					flyout.Invalidate()
				})
			})
		}

		offLocale = mygo.App.OnLocaleChanged(func(string) {
			var snap ipcclient.Snapshot
			if opts.Client != nil {
				snap = opts.Client.Snapshot()
			} else {
				snap = vs.snapshot.Peek()
			}
			tc.sync(snap)
			if flyout != nil {
				flyout.Invalidate()
			}
		})

		watchCtx, watchCancel := context.WithCancel(ctx)
		go func() {
			<-watchCtx.Done()
			if ctx.Err() != nil {
				mygo.App.Quit()
			}
		}()

		mygo.App.OnWillQuit(func(*mygo.QuitEvent) {
			watchCancel()
			if offLocale != nil {
				offLocale()
			}
			if unsub != nil {
				unsub()
			}
			tc.destroy()
		})
	})

	runErr := mygo.App.Run()
	return errors.Join(readyErr, runErr)
}
