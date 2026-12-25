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
				ui.Text("insync-alt").Style(titleStyle)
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
			})

			renderConnectionAndBanners(vs)

			ui.Tabs(vs.activeTab, "Overview", "Accounts & Mappings", "Selective Sync & Ignore", "Conflicts")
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
				ui.Text("Disconnected from syncd").Style(bodyStrongStyle)
				ui.Show(func() bool {
					return vs.snapshot.Get().LastError != ""
				}, func() {
					ui.Text(func() string {
						return vs.snapshot.Get().LastError
					}).Style(smallMutedStyle)
				})
			})
			ui.Button("Reconnect").Disabled(func() bool {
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
			ui.Button("Dismiss").OnClick(vs.clearBanners)
		})
	})

	ui.Show(func() bool {
		return vs.bannerInfo.Get() != ""
	}, func() {
		ui.Row().Style(bannerInfoStyle).Children(func() {
			ui.Text(func() string {
				return vs.bannerInfo.Get()
			}).Style(bodyStyle, s.Grow(1), s.MinWidth(0))
			ui.Button("Dismiss").OnClick(vs.clearBanners)
		})
	})
}

func renderOverviewTab(vs *viewState) {
	// Action bar.
	ui.Row().Style(toolbarRowStyle).Children(func() {
		ui.Button(func() string {
			if vs.snapshot.Get().Status.GlobalPaused {
				return "Resume All"
			}
			return "Pause All"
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

		ui.Button("Scan Now").Disabled(func() bool {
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
				vs.setInfo("Scan requested.")
			})
		})

		ui.Show(func() bool {
			st := effectiveState(vs.snapshot.Get())
			return st == "degraded" || st == "offline"
		}, func() {
			ui.PrimaryButton("Retry Errors").Disabled(func() bool {
				snap := vs.snapshot.Get()
				return vs.client == nil || !snap.Connected || vs.busy.Get()
			}).OnClick(func() {
				if vs.client == nil {
					return
				}
				vs.runAsync(ui.Current(), vs.client.RetryAll, func() {
					vs.setInfo("Retry queued for failed items.")
				})
			})
		})

		ui.Spacer()

		ui.Button("Refresh").Disabled(func() bool {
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
		renderKPICard("Status", func() string {
			return friendlyState(vs.snapshot.Get())
		})
		renderKPICard("Accounts", func() string {
			return fmt.Sprintf("%d", len(vs.snapshot.Get().Accounts))
		})
		renderKPICard("Mappings", func() string {
			return fmt.Sprintf("%d", len(vs.snapshot.Get().Mappings))
		})
		renderKPICard("Conflicts", func() string {
			return fmt.Sprintf("%d", vs.snapshot.Get().PendingConflictCount())
		})
	})

	// Scrollable details.
	ui.ScrollView().Style(scrollAreaStyle).Children(func() {
		ui.Column().Style(scrollContentStyle).Children(func() {
			// Active transfers.
			ui.Column().Style(cardStyle).Children(func() {
				ui.Text("Active Transfers").Style(sectionTitleStyle)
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
					ui.Text("No active transfers").Style(mutedStyle)
				})
			})

			// Mappings overview.
			ui.Column().Style(cardStyle).Children(func() {
				ui.Text("Mappings").Style(sectionTitleStyle)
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
					ui.Text("No folder mappings configured").Style(mutedStyle)
				})
			})

			// Recent activity.
			ui.Column().Style(cardStyle).Children(func() {
				ui.Text("Recent Activity").Style(sectionTitleStyle)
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
					ui.Text("No recent activity").Style(mutedStyle)
				})
			})
		})
	})
}

func renderKPICard(label string, value func() string) {
	ui.Column().Style(kpiCardStyle).Children(func() {
		ui.Text(label).Style(metricLabelStyle)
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
			ui.Text(status).Style(smallMutedStyle)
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
