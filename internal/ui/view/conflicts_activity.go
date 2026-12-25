package view

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	s "github.com/egoist/mygo/style"
	"github.com/egoist/mygo/ui"

	"insync-alt/internal/ui/ipcclient"
	"insync-alt/pkg/ipc"
)

func keepRemoteBackupHint() string {
	return tr("conflicts.keep_remote_backup_hint")
}

func keepLocalDownloadHint() string {
	return tr("conflicts.keep_local_download_hint")
}

var (
	globalConflictPolicies = []string{"queue", "auto_rename"}
	conflictStatusFilters  = []string{"pending", "resolved", "all"}
)

func renderConflictsTab(vs *viewState) {
	initSnap := vs.snapshot.Peek()
	initGlobalPolicy := strings.TrimSpace(initSnap.Status.DefaultConflictPolicy)
	if initGlobalPolicy != "queue" && initGlobalPolicy != "auto_rename" {
		initGlobalPolicy = "queue"
	}
	globalPolicy := ui.NewSignal(initGlobalPolicy)

	conflictMapFilter := ui.NewSignal("")
	conflictStatusFilter := ui.NewSignal("pending")
	selectedConflicts := ui.NewSet[string]()

	activityMapFilter := ui.NewSignal("")
	activitySearch := ui.NewSignal("")
	refreshedActivities := ui.NewSignalFunc([]ipc.ActivityInfo(nil), nil)

	// Keep globalPolicy in sync with refreshed snapshot status without firing RPCs.
	ui.Watch(func() string {
		p := strings.TrimSpace(vs.snapshot.Get().Status.DefaultConflictPolicy)
		if p == "queue" || p == "auto_rename" {
			return p
		}
		return ""
	}, func(p, _ string) {
		if p != "" {
			globalPolicy.Set(p)
		}
	})

	filteredConflicts := ui.NewMemoFunc(func() []ipc.ConflictInfo {
		snap := vs.snapshot.Get()
		mapID := conflictMapFilter.Get()
		status := conflictStatusFilter.Get()
		out := make([]ipc.ConflictInfo, 0, len(snap.Conflicts))
		for _, c := range snap.Conflicts {
			if mapID != "" && c.MappingID != mapID {
				continue
			}
			if status != "all" && status != "" && c.Status != status {
				continue
			}
			out = append(out, c)
		}
		return out
	}, nil)

	selectedPendingConflicts := func() []ipc.ConflictInfo {
		snap := vs.snapshot.Get()
		visible := filteredConflicts.Get()
		keys := selectedConflicts.Keys()
		if len(keys) == 0 {
			return nil
		}
		keySet := make(map[string]struct{}, len(keys))
		for _, k := range keys {
			keySet[k] = struct{}{}
		}
		var out []ipc.ConflictInfo
		for _, c := range visible {
			if _, ok := keySet[c.ID]; ok && c.Status == "pending" {
				out = append(out, c)
			}
		}
		// Keep snap read tracked cleanly for backup-mode checks.
		_ = snap.Mappings
		return out
	}

	hasSelectedBackup := func() bool {
		snap := vs.snapshot.Get()
		for _, c := range selectedPendingConflicts() {
			if isBackupMapping(snap, c.MappingID) {
				return true
			}
		}
		return false
	}

	hasSelectedDownload := func() bool {
		snap := vs.snapshot.Get()
		for _, c := range selectedPendingConflicts() {
			if isDownloadMapping(snap, c.MappingID) {
				return true
			}
		}
		return false
	}

	filteredActivities := ui.NewMemoFunc(func() []ipc.ActivityInfo {
		snap := vs.snapshot.Get()
		fetched := refreshedActivities.Get()
		mapID := activityMapFilter.Get()
		query := strings.ToLower(strings.TrimSpace(activitySearch.Get()))

		merged := mergeActivities(snap.Activities, fetched)
		out := make([]ipc.ActivityInfo, 0, len(merged))
		for _, a := range merged {
			if mapID != "" && a.MappingID != mapID {
				continue
			}
			if query != "" {
				if !strings.Contains(strings.ToLower(a.RelPath), query) &&
					!strings.Contains(strings.ToLower(a.Kind), query) &&
					!strings.Contains(strings.ToLower(a.Message), query) {
					continue
				}
			}
			out = append(out, a)
		}
		return out
	}, nil)

	mappingFilterIDs := func() []string {
		ms := vs.snapshot.Get().Mappings
		ids := make([]string, 0, len(ms)+1)
		ids = append(ids, "")
		for _, m := range ms {
			ids = append(ids, m.ID)
		}
		return ids
	}
	mappingFilterName := func(id string) string {
		if id == "" {
			return tr("conflicts.filter.all_mappings")
		}
		snap := vs.snapshot.Get()
		if m, ok := findMapping(snap, id); ok {
			return mappingLabel(snap, m)
		}
		return id
	}

	runBatchResolve := func(resolution string) {
		if vs.client == nil {
			return
		}
		c := ui.Current()
		snap := vs.snapshot.Peek()
		var batch []ipc.ConflictInfo
		for _, item := range filteredConflicts.Get() {
			if selectedConflicts.PeekHas(item.ID) && item.Status == "pending" {
				batch = append(batch, item)
			}
		}
		if len(batch) == 0 {
			return
		}
		vs.busy.Set(true)
		vs.clearBanners()
		go func() {
			succeeded, resolvedIDs, errs := resolveConflictsBatch(context.Background(), vs.client, snap, batch, resolution)
			c.Post(func() {
				vs.busy.Set(false)
				for _, id := range resolvedIDs {
					selectedConflicts.Delete(id)
				}
				if len(errs) > 0 {
					vs.setError(trf("conflicts.batch_partial", map[string]any{
						"succeeded": succeeded,
						"failed":    len(errs),
						"errs":      strings.Join(errs, "; "),
					}))
					return
				}
				vs.setInfo(trf("conflicts.batch_resolved", map[string]any{"count": succeeded}))
			})
		}()
	}

	ui.ScrollView().Style(scrollAreaStyle).Children(func() {
		ui.Column().Style(scrollContentStyle).Children(func() {
			// Conflict Policy section.
			ui.Column().Style(cardStyle).Children(func() {
				ui.Row().Style(rowCenterStyle, s.Wrap(true)).Children(func() {
					ui.Text(func() string { return tr("conflicts.policy.title") }).Style(sectionTitleStyle)
					ui.Spacer()
					ui.Text(func() string { return tr("conflicts.policy.global_default") }).Style(fieldLabelStyle)
					ui.SelectNamed(globalPolicy, globalConflictPolicies, friendlyPolicy).Label(func() string { return tr("conflicts.policy.global_label") }).Disabled(func() bool {
						return vs.client == nil || !vs.snapshot.Get().Connected || vs.busy.Get()
					}).OnChange(func() {
						if vs.client == nil {
							return
						}
						policy := globalPolicy.Peek()
						vs.runAsync(ui.Current(), func(ctx context.Context) error {
							_, err := vs.client.SetConflictPolicy(ctx, "", policy)
							return err
						}, func() {
							vs.setInfo(tr("conflicts.policy.global_updated"))
						})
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
							initPol := strings.TrimSpace(m.ConflictPolicy)
							if initPol == "" {
								initPol = "inherit"
							}
							rowPolicy := ui.NewSignal(initPol)
							ui.Watch(func() string {
								if latest, ok := findMapping(vs.snapshot.Get(), m.ID); ok {
									if p := strings.TrimSpace(latest.ConflictPolicy); p != "" {
										return p
									}
								}
								return "inherit"
							}, func(p, _ string) {
								rowPolicy.Set(p)
							})

							mode := m.Mode
							if mode == "" {
								mode = "two_way"
							}
							ui.Row().Style(listItemStyle, s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(8), s.Wrap(true)).Children(func() {
								ui.Text(func() string {
									return mappingLabel(vs.snapshot.Get(), m)
								}).Style(ellipsisTextStyle)
								ui.Text(func() string { return friendlySyncMode(mode) }).Style(mappingModeBadgeStyle(mode))
								ui.SelectNamed(rowPolicy, conflictPolicies, friendlyPolicy).Label(func() string {
									return trf("conflicts.policy.for_mapping", map[string]any{"id": m.ID})
								}).Disabled(func() bool {
									return vs.client == nil || !vs.snapshot.Get().Connected || vs.busy.Get()
								}).OnChange(func() {
									if vs.client == nil {
										return
									}
									pol := rowPolicy.Peek()
									vs.runAsync(ui.Current(), func(ctx context.Context) error {
										_, err := vs.client.SetConflictPolicy(ctx, m.ID, pol)
										return err
									}, func() {
										vs.setInfo(tr("conflicts.policy.mapping_updated"))
									})
								})
							})
						})
					})
				})
			})

			// Conflict Center section.
			ui.Column().Style(cardStyle).Children(func() {
				ui.Row().Style(rowCenterStyle, s.Wrap(true)).Children(func() {
					ui.Text(func() string { return tr("conflicts.center.title") }).Style(sectionTitleStyle)
					ui.Spacer()
					ui.SelectNamed(conflictMapFilter, mappingFilterIDs, mappingFilterName).Label(func() string { return tr("conflicts.filter.by_mapping") })
					ui.SelectNamed(conflictStatusFilter, conflictStatusFilters, friendlyConflictStatus).Label(func() string { return tr("conflicts.filter.by_status") })
				})

				ui.Row().Style(toolbarRowStyle).Children(func() {
					ui.Button(func() string { return tr("action.select_all") }).OnClick(func() {
						for _, item := range filteredConflicts.Get() {
							if item.Status == "pending" {
								selectedConflicts.Add(item.ID)
							}
						}
					})
					ui.Button(func() string { return tr("action.clear") }).OnClick(func() {
						selectedConflicts.Clear()
					})
					ui.Text(func() string {
						return trf("conflicts.selected_count", map[string]any{"count": len(selectedPendingConflicts())})
					}).Style(smallMutedStyle)
					ui.Spacer()
					ui.Button(func() string { return tr("conflicts.keep_local") }).Label(func() string { return tr("conflicts.batch_keep_local") }).Disabled(func() bool {
						return vs.client == nil || !vs.snapshot.Get().Connected || vs.busy.Get() || len(selectedPendingConflicts()) == 0 || hasSelectedDownload()
					}).OnClick(func() {
						runBatchResolve("keep_local")
					})
					ui.Button(func() string { return tr("conflicts.keep_remote") }).Label(func() string { return tr("conflicts.batch_keep_remote") }).Disabled(func() bool {
						return vs.client == nil || !vs.snapshot.Get().Connected || vs.busy.Get() || len(selectedPendingConflicts()) == 0 || hasSelectedBackup()
					}).OnClick(func() {
						runBatchResolve("keep_remote")
					})
					ui.Button(func() string { return tr("conflicts.keep_both") }).Label(func() string { return tr("conflicts.batch_keep_both") }).Disabled(func() bool {
						return vs.client == nil || !vs.snapshot.Get().Connected || vs.busy.Get() || len(selectedPendingConflicts()) == 0
					}).OnClick(func() {
						runBatchResolve("keep_both")
					})
				})

				ui.Show(hasSelectedBackup, func() {
					ui.Row().Style(bannerWarnStyle).Children(func() {
						ui.Text(func() string { return keepRemoteBackupHint() }).Style(bodyStyle)
					})
				})
				ui.Show(hasSelectedDownload, func() {
					ui.Row().Style(bannerWarnStyle).Children(func() {
						ui.Text(func() string { return keepLocalDownloadHint() }).Style(bodyStyle)
					})
				})

				ui.Show(func() bool {
					return len(filteredConflicts.Get()) > 0
				}, func() {
					ui.Column().Style(sectionStyle).Children(func() {
						ui.For(filteredConflicts.Get, func(item ipc.ConflictInfo) string {
							return item.ID
						}, func(item ipc.ConflictInfo) {
							renderConflictRow(vs, item, selectedConflicts)
						})
					})
				}, func() {
					ui.Text(func() string { return tr("conflicts.empty") }).Style(mutedStyle)
				})
			})

			// Activity Log section.
			ui.Column().Style(cardStyle).Children(func() {
				ui.Row().Style(rowCenterStyle, s.Wrap(true)).Children(func() {
					ui.Text(func() string { return tr("activity.title") }).Style(sectionTitleStyle)
					ui.Spacer()
					ui.SelectNamed(activityMapFilter, mappingFilterIDs, mappingFilterName).Label(func() string { return tr("activity.filter_mapping") }).OnChange(func() {
						refreshedActivities.Set(nil)
					})
					ui.TextInput(activitySearch).Placeholder(func() string { return tr("activity.search_placeholder") }).Label(func() string { return tr("activity.search_label") }).Style(s.Width(220))
					ui.Button(func() string { return tr("action.refresh") }).Label(func() string { return tr("activity.refresh_label") }).Disabled(func() bool {
						return vs.client == nil || !vs.snapshot.Get().Connected || vs.busy.Get()
					}).OnClick(func() {
						if vs.client == nil {
							return
						}
						c := ui.Current()
						mapFilter := activityMapFilter.Peek()
						vs.runAsync(c, func(ctx context.Context) error {
							items, err := vs.client.ListActivities(ctx, ipc.ActivityListParams{
								MappingID: mapFilter,
								Limit:     ipcclient.DefaultActivityLimit,
							})
							if err != nil {
								return err
							}
							c.Post(func() {
								refreshedActivities.Set(items)
							})
							return nil
						}, nil)
					})
				})

				ui.Show(func() bool {
					return len(filteredActivities.Get()) > 0
				}, func() {
					ui.Column().Style(sectionStyle).Children(func() {
						ui.For(filteredActivities.Get, func(a ipc.ActivityInfo) int64 {
							return a.ID
						}, func(a ipc.ActivityInfo) {
							renderActivityRow(a)
						})
					})
				}, func() {
					ui.Text(func() string { return tr("activity.empty") }).Style(mutedStyle)
				})
			})
		})
	})
}

func renderConflictRow(vs *viewState, item ipc.ConflictInfo, selected *ui.Set[string]) {
	checked := ui.NewSignal(selected.PeekHas(item.ID))
	ui.Watch(func() bool {
		return selected.Has(item.ID)
	}, func(v, _ bool) {
		checked.Set(v)
	})

	ui.Column().Style(listItemStyle).Children(func() {
		ui.Row().Style(rowCenterStyle, s.Wrap(true)).Children(func() {
			if item.Status == "pending" {
				ui.Checkbox(checked, "").Label(func() string {
					return trf("conflicts.select_row", map[string]any{"id": item.ID})
				}).OnChange(func() {
					selected.Set(item.ID, checked.Peek())
				})
			}
			ui.Text(item.Kind).Style(badgePillStyle)
			ui.Text(item.RelPath).Style(ellipsisTextStyle)
			ui.Text(func() string {
				snap := vs.snapshot.Get()
				if m, ok := findMapping(snap, item.MappingID); ok {
					return mappingLabel(snap, m)
				}
				return item.MappingID
			}).Style(smallMutedStyle)
			ui.Text(func() string {
				if m, ok := findMapping(vs.snapshot.Get(), item.MappingID); ok {
					return friendlySyncMode(m.Mode)
				}
				return friendlySyncMode("two_way")
			}).Style(s.Dynamic(func() s.Attr {
				if m, ok := findMapping(vs.snapshot.Get(), item.MappingID); ok {
					return mappingModeBadgeStyle(m.Mode)
				}
				return badgePillStyle
			}))
			ui.Text(func() string { return friendlyConflictStatus(item.Status) }).Style(smallMutedStyle)
			if item.Resolution != "" {
				ui.Text(func() string { return friendlyConflictResolution(item.Resolution) }).Style(badgePillStyle)
			}
		})

		ui.Row().Style(rowStyle, s.Wrap(true)).Children(func() {
			ui.Column().Style(subPanelStyle, s.Grow(1), s.MinWidth(180)).Children(func() {
				ui.Text(func() string { return tr("conflicts.local") }).Style(fieldLabelStyle)
				ui.Text(func() string { return formatConflictMeta(item.LocalMetaJSON) }).Style(smallMutedStyle)
			})
			ui.Column().Style(subPanelStyle, s.Grow(1), s.MinWidth(180)).Children(func() {
				ui.Text(func() string { return tr("conflicts.remote") }).Style(fieldLabelStyle)
				ui.Text(func() string { return formatConflictMeta(item.RemoteMetaJSON) }).Style(smallMutedStyle)
			})
		})

		if item.Status == "pending" {
			ui.Row().Style(rowCenterStyle, s.Wrap(true)).Children(func() {
				ui.Show(func() bool {
					return isBackupMapping(vs.snapshot.Get(), item.MappingID)
				}, func() {
					ui.Text(func() string { return tr("conflicts.backup_hint_row") }).Style(smallMutedStyle)
				})
				ui.Show(func() bool {
					return isDownloadMapping(vs.snapshot.Get(), item.MappingID)
				}, func() {
					ui.Text(func() string { return tr("conflicts.download_hint_row") }).Style(smallMutedStyle)
				})
				ui.Spacer()
				ui.Button(func() string { return tr("conflicts.keep_local") }).Label(func() string {
					return trf("conflicts.keep_local_row", map[string]any{"id": item.ID})
				}).Disabled(func() bool {
					return vs.client == nil || !vs.snapshot.Get().Connected || vs.busy.Get() || isDownloadMapping(vs.snapshot.Get(), item.MappingID)
				}).OnClick(func() {
					resolveSingleConflict(vs, item.ID, "keep_local", selected)
				})
				ui.Button(func() string { return tr("conflicts.keep_remote") }).Label(func() string {
					return trf("conflicts.keep_remote_row", map[string]any{"id": item.ID})
				}).Disabled(func() bool {
					return vs.client == nil || !vs.snapshot.Get().Connected || vs.busy.Get() || isBackupMapping(vs.snapshot.Get(), item.MappingID)
				}).OnClick(func() {
					resolveSingleConflict(vs, item.ID, "keep_remote", selected)
				})
				ui.Button(func() string { return tr("conflicts.keep_both") }).Label(func() string {
					return trf("conflicts.keep_both_row", map[string]any{"id": item.ID})
				}).Disabled(func() bool {
					return vs.client == nil || !vs.snapshot.Get().Connected || vs.busy.Get()
				}).OnClick(func() {
					resolveSingleConflict(vs, item.ID, "keep_both", selected)
				})
			})
		}
	})
}

func resolveSingleConflict(vs *viewState, conflictID, resolution string, selected *ui.Set[string]) {
	if vs.client == nil {
		return
	}
	if resolution == "keep_remote" {
		snap := vs.snapshot.Peek()
		for _, c := range snap.Conflicts {
			if c.ID == conflictID && isBackupMapping(snap, c.MappingID) {
				vs.setError(keepRemoteBackupHint())
				return
			}
		}
	}
	if resolution == "keep_local" {
		snap := vs.snapshot.Peek()
		for _, c := range snap.Conflicts {
			if c.ID == conflictID && isDownloadMapping(snap, c.MappingID) {
				vs.setError(keepLocalDownloadHint())
				return
			}
		}
	}
	c := ui.Current()
	vs.runAsync(c, func(ctx context.Context) error {
		_, err := vs.client.ResolveConflict(ctx, conflictID, resolution)
		return err
	}, func() {
		selected.Delete(conflictID)
		vs.setInfo(tr("conflicts.resolved_one"))
	})
}

func resolveConflictsBatch(
	ctx context.Context,
	client *ipcclient.Client,
	snap ipcclient.Snapshot,
	conflicts []ipc.ConflictInfo,
	resolution string,
) (succeeded int, resolvedIDs []string, errs []string) {
	for _, c := range conflicts {
		if resolution == "keep_remote" && isBackupMapping(snap, c.MappingID) {
			errs = append(errs, fmt.Sprintf("%s: %s", c.RelPath, keepRemoteBackupHint()))
			continue
		}
		if resolution == "keep_local" && isDownloadMapping(snap, c.MappingID) {
			errs = append(errs, fmt.Sprintf("%s: %s", c.RelPath, keepLocalDownloadHint()))
			continue
		}
		if c.Status != "pending" {
			continue
		}
		if _, err := client.ResolveConflict(ctx, c.ID, resolution); err != nil {
			errs = append(errs, fmt.Sprintf("%s: %s", c.RelPath, err.Error()))
			continue
		}
		succeeded++
		resolvedIDs = append(resolvedIDs, c.ID)
	}
	return succeeded, resolvedIDs, errs
}

func formatConflictMeta(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || trimmed == "{}" {
		return tr("conflicts.meta.missing")
	}
	var obj struct {
		Size        *int64 `json:"size"`
		ModTime     string `json:"modTime"`
		ModTimeAlt  string `json:"mod_time"`
		ContentHash string `json:"contentHash"`
		HashAlt     string `json:"content_hash"`
		ETag        string `json:"etag"`
		IsDir       bool   `json:"isDir"`
		IsDirAlt    bool   `json:"is_dir"`
	}
	if err := json.Unmarshal([]byte(trimmed), &obj); err != nil {
		return trimmed
	}
	var parts []string
	if obj.IsDir || obj.IsDirAlt {
		parts = append(parts, tr("conflicts.meta.folder"))
	} else if obj.Size != nil {
		parts = append(parts, formatBytes(*obj.Size))
	}
	mod := obj.ModTime
	if mod == "" {
		mod = obj.ModTimeAlt
	}
	if mod != "" {
		if t, err := time.Parse(time.RFC3339Nano, mod); err == nil {
			if !t.IsZero() {
				parts = append(parts, t.Local().Format("2006-01-02 15:04:05"))
			}
		} else if t, err := time.Parse(time.RFC3339, mod); err == nil {
			if !t.IsZero() {
				parts = append(parts, t.Local().Format("2006-01-02 15:04:05"))
			}
		} else {
			parts = append(parts, mod)
		}
	}
	hash := obj.ContentHash
	if hash == "" {
		hash = obj.HashAlt
	}
	if hash != "" {
		if len(hash) > 12 {
			hash = hash[:12]
		}
		parts = append(parts, trf("conflicts.meta.hash", map[string]any{"hash": hash}))
	}
	if obj.ETag != "" {
		etag := obj.ETag
		if len(etag) > 16 {
			etag = etag[:16]
		}
		parts = append(parts, trf("conflicts.meta.etag", map[string]any{"etag": etag}))
	}
	if len(parts) == 0 {
		return trimmed
	}
	return strings.Join(parts, " · ")
}

func mergeActivities(live, fetched []ipc.ActivityInfo) []ipc.ActivityInfo {
	if len(fetched) == 0 {
		return live
	}
	seen := make(map[int64]struct{}, len(live)+len(fetched))
	out := make([]ipc.ActivityInfo, 0, len(live)+len(fetched))
	for _, a := range live {
		if a.ID != 0 {
			seen[a.ID] = struct{}{}
		}
		out = append(out, a)
	}
	for _, a := range fetched {
		if a.ID != 0 {
			if _, ok := seen[a.ID]; ok {
				continue
			}
			seen[a.ID] = struct{}{}
		}
		out = append(out, a)
	}
	return out
}
