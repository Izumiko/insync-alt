package view

import (
	"context"
	"fmt"

	s "github.com/egoist/mygo/style"
	"github.com/egoist/mygo/ui"

	"insync-alt/pkg/ipc"
)

func mainView(vs *viewState) func() {
	return func() {
		ui.Column().Style(pageStyle).Children(func() {
			// Header bar.
			ui.Row().Style(rowCenterStyle).Children(func() {
				ui.Column().Style(statusDotBaseStyle, s.Background(func() s.Color {
					return statusColor(effectiveState(vs.snapshot.Get()))
				}))
				ui.Text(tr("app.name")).Style(titleStyle)
				if vs.opts.Version != "" {
					ui.Text(vs.opts.Version).Style(smallMutedStyle)
				}
				ui.Spacer()
				ui.Row().Style(statusPillStyle).Children(func() {
					ui.Text(func() string {
						return friendlyState(vs.snapshot.Get())
					}).Style(bodyStrongStyle)
				})
				ui.Show(func() bool {
					return vs.snapshot.Get().PendingConflictCount() > 0
				}, func() {
					ui.Button(func() string {
						return formatConflictsLabel(vs.snapshot.Get().PendingConflictCount())
					}).Style(conflictBadgeStyle).OnClick(func() {
						vs.openDashboard(TabConflicts)
					})
				})
				ui.SelectNamed(vs.themeMode, themeModes, friendlyThemeMode).
					Label(func() string { return tr("header.theme_label") }).
					Style(s.MinWidth(104)).
					OnChange(func() {
						vs.setTheme(vs.themeMode.Peek())
					})
				ui.Button(func() string {
					return tr("header.lang_switch")
				}).Label(func() string {
					return tr("header.lang_switch_label")
				}).OnClick(vs.switchLocale)
			})

			renderConnectionAndBanners(vs)

			ui.Tabs(vs.activeTab, tr("tab.overview"), tr("tab.accounts"), tr("tab.rules"), tr("tab.conflicts"))
			ui.TabPanels(vs.activeTab,
				func() { renderOverviewTab(vs) },
				func() { renderAccountsMappingsTab(vs) },
				func() { renderRulesTab(vs) },
				func() { renderConflictsTab(vs) },
			)
		})
	}
}

func renderConnectionAndBanners(vs *viewState) {
	ui.Show(func() bool {
		return !vs.snapshot.Get().Connected
	}, func() {
		ui.Row().Style(bannerWarnStyle).Children(func() {
			ui.Column().Style(s.Grow(1), s.MinWidth(0), s.Gap(2)).Children(func() {
				ui.Text(func() string {
					return tr("banner.disconnected")
				}).Style(bodyStrongStyle)
				ui.Show(func() bool {
					return vs.snapshot.Get().LastError != ""
				}, func() {
					ui.Text(func() string {
						return vs.snapshot.Get().LastError
					}).Style(smallMutedStyle)
				})
			})
			ui.Button(func() string {
				return tr("banner.reconnect")
			}).Disabled(func() bool {
				return vs.client == nil
			}).OnClick(func() {
				if vs.client != nil {
					vs.client.TriggerReconnect()
				}
			})
		})
	})

	ui.Show(func() bool {
		return vs.bannerErr.Get() != ""
	}, func() {
		ui.Row().Style(bannerErrStyle).Children(func() {
			ui.Text(func() string {
				return vs.bannerErr.Get()
			}).Style(errorTextStyle, s.Grow(1), s.MinWidth(0))
			ui.Button(func() string {
				return tr("banner.dismiss")
			}).OnClick(vs.clearBanners)
		})
	})

	ui.Show(func() bool {
		return vs.bannerInfo.Get() != ""
	}, func() {
		ui.Row().Style(bannerInfoStyle).Children(func() {
			ui.Text(func() string {
				return vs.bannerInfo.Get()
			}).Style(bodyStyle, s.Grow(1), s.MinWidth(0))
			ui.Button(func() string {
				return tr("banner.dismiss")
			}).OnClick(vs.clearBanners)
		})
	})
}

func renderOverviewTab(vs *viewState) {
	// Action bar.
	ui.Row().Style(toolbarRowStyle).Children(func() {
		ui.Button(func() string {
			if vs.snapshot.Get().Status.GlobalPaused {
				return tr("action.resume_all")
			}
			return tr("action.pause_all")
		}).Disabled(func() bool {
			snap := vs.snapshot.Get()
			return vs.client == nil || !snap.Connected || vs.busy.Get()
		}).OnClick(func() {
			if vs.client == nil {
				return
			}
			c := ui.Current()
			if vs.snapshot.Peek().Status.GlobalPaused {
				vs.runAsync(c, vs.client.ResumeAll, nil)
				return
			}
			vs.runAsync(c, vs.client.PauseAll, nil)
		})

		ui.Button(func() string {
			return tr("action.scan_now")
		}).Disabled(func() bool {
			snap := vs.snapshot.Get()
			return vs.client == nil || !snap.Connected || vs.busy.Get()
		}).OnClick(func() {
			if vs.client == nil {
				return
			}
			c := ui.Current()
			vs.runAsync(c, func(ctx context.Context) error {
				return vs.client.TriggerScan(ctx, "")
			}, func() {
				vs.setInfo(tr("overview.info.scan_requested"))
			})
		})

		ui.Show(func() bool {
			st := effectiveState(vs.snapshot.Get())
			return st == "degraded" || st == "offline"
		}, func() {
			ui.PrimaryButton(func() string {
				return tr("action.retry_errors")
			}).Disabled(func() bool {
				snap := vs.snapshot.Get()
				return vs.client == nil || !snap.Connected || vs.busy.Get()
			}).OnClick(func() {
				if vs.client == nil {
					return
				}
				vs.runAsync(ui.Current(), vs.client.RetryAll, func() {
					vs.setInfo(tr("overview.info.retry_queued"))
				})
			})
		})

		ui.Spacer()

		ui.Button(func() string {
			return tr("action.refresh")
		}).Disabled(func() bool {
			snap := vs.snapshot.Get()
			return vs.client == nil || !snap.Connected || vs.busy.Get()
		}).OnClick(func() {
			if vs.client == nil {
				return
			}
			vs.runAsync(ui.Current(), vs.client.Refresh, nil)
		})
	})

	// Summary cards.
	ui.Row().Style(rowStyle).Children(func() {
		renderKPICard("overview.kpi.status", func() string {
			return friendlyState(vs.snapshot.Get())
		})
		renderKPICard("overview.kpi.accounts", func() string {
			return fmt.Sprintf("%d", len(vs.snapshot.Get().Accounts))
		})
		renderKPICard("overview.kpi.mappings", func() string {
			return fmt.Sprintf("%d", len(vs.snapshot.Get().Mappings))
		})
		renderKPICard("overview.kpi.conflicts", func() string {
			return fmt.Sprintf("%d", vs.snapshot.Get().PendingConflictCount())
		})
	})

	// Scrollable details.
	ui.ScrollView().Style(scrollAreaStyle).Children(func() {
		ui.Column().Style(scrollContentStyle).Children(func() {
			// Active transfers.
			ui.Column().Style(cardStyle).Children(func() {
				ui.Text(func() string {
					return tr("overview.section.active_transfers")
				}).Style(sectionTitleStyle)
				ui.Show(func() bool {
					return len(vs.snapshot.Get().ActiveTransfers) > 0
				}, func() {
					ui.Column().Style(sectionStyle).Children(func() {
						ui.For(func() []ipc.TransferProgressItem {
							return vs.snapshot.Get().ActiveTransfers
						}, transferKey, func(item ipc.TransferProgressItem) {
							renderTransferRow(item)
						})
					})
				}, func() {
					ui.Text(func() string {
						return tr("overview.empty.transfers")
					}).Style(mutedStyle)
				})
			})

			// Mappings overview.
			ui.Column().Style(cardStyle).Children(func() {
				ui.Text(func() string {
					return tr("overview.section.mappings")
				}).Style(sectionTitleStyle)
				ui.Show(func() bool {
					return len(vs.snapshot.Get().Mappings) > 0
				}, func() {
					ui.Column().Style(sectionStyle).Children(func() {
						ui.For(func() []ipc.MappingInfo {
							return vs.snapshot.Get().Mappings
						}, func(m ipc.MappingInfo) string {
							return m.ID
						}, func(m ipc.MappingInfo) {
							renderMappingSummaryRow(m)
						})
					})
				}, func() {
					ui.Text(func() string {
						return tr("overview.empty.mappings")
					}).Style(mutedStyle)
				})
			})

			// Recent activity.
			ui.Column().Style(cardStyle).Children(func() {
				ui.Text(func() string {
					return tr("overview.section.recent_activity")
				}).Style(sectionTitleStyle)
				ui.Show(func() bool {
					return len(vs.snapshot.Get().Activities) > 0
				}, func() {
					ui.Column().Style(sectionStyle).Children(func() {
						ui.For(func() []ipc.ActivityInfo {
							return vs.snapshot.Get().Activities
						}, func(a ipc.ActivityInfo) int64 {
							return a.ID
						}, func(a ipc.ActivityInfo) {
							renderActivityRow(a)
						})
					})
				}, func() {
					ui.Text(func() string {
						return tr("overview.empty.activity")
					}).Style(mutedStyle)
				})
			})
		})
	})
}

func renderKPICard(labelKey string, value func() string) {
	ui.Column().Style(kpiCardStyle).Children(func() {
		ui.Text(func() string {
			return tr(labelKey)
		}).Style(metricLabelStyle)
		ui.Text(value).Style(metricValueStyle)
	})
}

func renderMappingSummaryRow(m ipc.MappingInfo) {
	status := m.Status
	if m.Paused {
		status = "paused"
	}
	if status == "" {
		status = "idle"
	}
	ui.Column().Style(listItemStyle).Children(func() {
		ui.Row().Style(rowCenterStyle).Children(func() {
			ui.Column().Style(statusDotBaseStyle, s.Background(statusColor(status)))
			ui.Text(fmt.Sprintf("%s → %s", m.LocalRoot, m.RemoteRoot)).Style(ellipsisTextStyle)
			ui.Text(func() string {
				return friendlySyncStatus(status)
			}).Style(smallMutedStyle)
		})
		if m.LastError != "" {
			ui.Text(m.LastError).Style(errorTextStyle)
		}
	})
}

func renderActivityRow(a ipc.ActivityInfo) {
	ts := ""
	if !a.CreatedAt.IsZero() {
		ts = a.CreatedAt.Local().Format("15:04:05")
	}
	ui.Row().Style(listItemStyle, s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(8)).Children(func() {
		ui.Text(a.Kind).Style(smallMutedStyle, s.NoShrink(true))
		ui.Column().Style(s.Grow(1), s.MinWidth(0), s.Gap(1)).Children(func() {
			ui.Text(a.Message).Style(bodyStyle)
			if a.RelPath != "" {
				ui.Text(a.RelPath).Style(smallMutedStyle)
			}
		})
		if ts != "" {
			ui.Text(ts).Style(smallMutedStyle, s.NoShrink(true))
		}
	})
}
