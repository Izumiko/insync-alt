package view

import (
	"fmt"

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
					ui.Text("insync-alt").Style(flyoutTitleStyle)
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

			ui.Text("Active Transfers").Style(sectionTitleStyle)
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
							return "Waiting for syncd..."
						}
						return "No active transfers"
					}).Style(mutedStyle)
				})
			})

			ui.Divider()

			ui.Row().Style(rowCenterStyle).Children(func() {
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

				ui.Spacer()

				ui.PrimaryButton("Open Dashboard").OnClick(func() {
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
	detail := fmt.Sprintf("%s · %s · ETA %s",
		formatBytes(item.BytesTransferred),
		formatRate(item.BytesPerSec),
		formatETA(item.ETASeconds),
	)
	if item.TotalBytes > 0 {
		detail = fmt.Sprintf("%s / %s · %s · ETA %s",
			formatBytes(item.BytesTransferred),
			formatBytes(item.TotalBytes),
			formatRate(item.BytesPerSec),
			formatETA(item.ETASeconds),
		)
	}
	ui.Column().Style(listItemStyle).Children(func() {
		ui.Row().Style(rowCenterStyle).Children(func() {
			ui.Text(dir).Style(bodyStrongStyle)
			ui.Text(item.RelPath).Style(ellipsisTextStyle)
		})
		ui.ProgressBar(transferProgress(item))
		ui.Text(detail).Style(smallMutedStyle)
	})
}
