package view

import (
	s "github.com/egoist/mygo/style"
	"github.com/egoist/mygo/ui"

	"insync-alt/pkg/ipc"
)

func flyoutView(vs *viewState) func() {
	return func() {
		ui.Column().Style(flyoutPageStyle).Children(func() {
			// Header: status dot, title/state, conflict badge.
			ui.Row().Style(rowCenterStyle).Children(func() {
				ui.Column().Style(statusDotBaseStyle, s.Background(func() s.Color {
					return statusColor(effectiveState(vs.snapshot.Get()))
				}))
				ui.Column().Style(s.Grow(1), s.MinWidth(0), s.Gap(1)).Children(func() {
					ui.Text(tr("app.name")).Style(flyoutTitleStyle)
					ui.Text(func() string {
						return friendlyState(vs.snapshot.Get())
					}).Style(mutedStyle)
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

			ui.Divider()

			renderConnectionAndBanners(vs)

			ui.Text(func() string {
				return tr("overview.section.active_transfers")
			}).Style(sectionTitleStyle)
			ui.ScrollView().Style(scrollAreaStyle).Children(func() {
				ui.Show(func() bool {
					return len(vs.snapshot.Get().ActiveTransfers) > 0
				}, func() {
					ui.Column().Style(s.Gap(6), s.PaddingRight(2)).Children(func() {
						ui.For(func() []ipc.TransferProgressItem {
							return vs.snapshot.Get().ActiveTransfers
						}, transferKey, func(item ipc.TransferProgressItem) {
							renderTransferRow(item)
						})
					})
				}, func() {
					ui.Text(func() string {
						if !vs.snapshot.Get().Connected {
							return tr("flyout.waiting_syncd")
						}
						return tr("overview.empty.transfers")
					}).Style(mutedStyle)
				})
			})

			ui.Divider()

			ui.Row().Style(rowCenterStyle).Children(func() {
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

				ui.Spacer()

				ui.PrimaryButton(func() string {
					return tr("flyout.open_dashboard")
				}).OnClick(func() {
					vs.openDashboard(TabOverview)
				})
			})
		})
	}
}

func renderTransferRow(item ipc.TransferProgressItem) {
	dir := "↓"
	if item.Direction == "upload" {
		dir = "↑"
	}
	ui.Column().Style(listItemStyle).Children(func() {
		ui.Row().Style(rowCenterStyle).Children(func() {
			ui.Text(dir).Style(bodyStrongStyle)
			ui.Text(item.RelPath).Style(ellipsisTextStyle)
		})
		ui.ProgressBar(transferProgress(item))
		ui.Text(func() string {
			eta := trf("transfer.eta", map[string]any{"eta": formatETA(item.ETASeconds)})
			if item.TotalBytes > 0 {
				return trf("transfer.detail_total", map[string]any{
					"transferred": formatBytes(item.BytesTransferred),
					"total":       formatBytes(item.TotalBytes),
					"rate":        formatRate(item.BytesPerSec),
					"eta":         eta,
				})
			}
			return trf("transfer.detail", map[string]any{
				"transferred": formatBytes(item.BytesTransferred),
				"rate":        formatRate(item.BytesPerSec),
				"eta":         eta,
			})
		}).Style(smallMutedStyle)
	})
}
