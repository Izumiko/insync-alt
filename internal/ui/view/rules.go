package view

import (
	"context"
	"maps"
	"path"
	"slices"
	"strings"

	s "github.com/egoist/mygo/style"
	"github.com/egoist/mygo/ui"

	"insync-alt/pkg/ipc"
)

type remoteTreeNode struct {
	RelPath  string
	Name     string
	IsDir    bool
	Size     int64
	ReadOnly bool
	Loaded   bool
	Children []*remoteTreeNode
}

var mappingIgnoreOptionChoices = []string{"inherit", "enabled", "disabled"}

func normalizeSelectiveDefaultValue(raw string) string {
	if strings.EqualFold(strings.TrimSpace(raw), "exclude") {
		return "exclude"
	}
	return "include"
}

func isNodeIncludedInDraft(relPath, draftDefault string, rules map[string]ipc.SelectiveRuleDTO) bool {
	rel := cleanRemoteRelPath(relPath)
	if rel != "" {
		if r, ok := rules[rel]; ok {
			return r.Rule != "exclude"
		}
		for cur := parentRemoteRelPath(rel); cur != ""; cur = parentRemoteRelPath(cur) {
			if r, ok := rules[cur]; ok {
				return r.Rule != "exclude"
			}
		}
	}
	return normalizeSelectiveDefaultValue(draftDefault) != "exclude"
}

func hasIncludedAncestorRule(relPath string, rules map[string]ipc.SelectiveRuleDTO) bool {
	for cur := parentRemoteRelPath(cleanRemoteRelPath(relPath)); cur != ""; cur = parentRemoteRelPath(cur) {
		if r, ok := rules[cur]; ok {
			return r.Rule != "exclude"
		}
	}
	return false
}

func switchSelectiveDefaultDraft(
	prevDefault string,
	nextDefault string,
	roots []*remoteTreeNode,
	rules map[string]ipc.SelectiveRuleDTO,
) map[string]ipc.SelectiveRuleDTO {
	prev := normalizeSelectiveDefaultValue(prevDefault)
	next := normalizeSelectiveDefaultValue(nextDefault)
	out := maps.Clone(rules)
	if out == nil {
		out = make(map[string]ipc.SelectiveRuleDTO)
	}
	if prev == next {
		return out
	}
	if prev == "include" && next == "exclude" {
		for _, root := range roots {
			rel := cleanRemoteRelPath(root.RelPath)
			if rel == "" {
				continue
			}
			r, exists := out[rel]
			if !exists {
				out[rel] = ipc.SelectiveRuleDTO{
					RelPath: rel,
					Rule:    "include",
				}
			} else if r.Rule != "exclude" {
				r.RelPath = rel
				r.Rule = "include"
				out[rel] = r
			}
		}
	}
	return out
}

func findRemoteTreeNode(nodes []*remoteTreeNode, relPath string) *remoteTreeNode {
	target := cleanRemoteRelPath(relPath)
	if target == "" {
		return nil
	}
	var walk func([]*remoteTreeNode) *remoteTreeNode
	walk = func(list []*remoteTreeNode) *remoteTreeNode {
		for _, n := range list {
			if n.RelPath == target {
				return n
			}
			if strings.HasPrefix(target, n.RelPath+"/") {
				if hit := walk(n.Children); hit != nil {
					return hit
				}
			}
		}
		return nil
	}
	return walk(nodes)
}

func renderRulesTab(vs *viewState) {
	initSnap := vs.snapshot.Peek()
	initMapID := ""
	if len(initSnap.Mappings) > 0 {
		initMapID = initSnap.Mappings[0].ID
	}

	selectedMappingID := ui.NewSignal(initMapID)

	// Selective sync state.
	treeRoots := ui.NewSignalFunc([]*remoteTreeNode(nil), nil)
	expandedDirs := ui.NewSet[string]()
	loadingDirs := ui.NewSet[string]()
	selectedTreePath := ui.NewSignal("")
	selectiveDefaultDraft := ui.NewSignal("include")
	selectiveRules := ui.NewSignalFunc(map[string]ipc.SelectiveRuleDTO{}, nil)
	selectiveDirty := ui.NewSignal(false)
	selectiveLoading := ui.NewSignal(false)
	selectiveRulesOK := ui.NewSignal(false)
	selectiveErr := ui.NewSignal("")

	// Ignore rules state.
	ignoreScopeIdx := ui.NewSignal(0) // 0 = global, 1 = selected mapping
	ignoreText := ui.NewSignal("")
	ignoreGitignoreEnabled := ui.NewSignal(false)
	ignoreSyncignoreEnabled := ui.NewSignal(false)
	ignoreGitignorePolicy := ui.NewSignal("inherit")
	ignoreSyncignorePolicy := ui.NewSignal("inherit")
	ignoreGlobalGitignore := ui.NewSignal(false)
	ignoreGlobalSyncignore := ui.NewSignal(false)
	ignoreDirty := ui.NewSignal(false)
	ignoreLoading := ui.NewSignal(false)
	ignoreLoadOK := ui.NewSignal(false)
	ignoreErr := ui.NewSignal("")

	selLoadSeq := 0
	ignLoadSeq := 0
	globalIgnoreLoaded := false
	loadedSelectiveMapID := ""
	lastSelectiveDefault := "include"

	clearSelectiveState := func() {
		selLoadSeq++
		loadedSelectiveMapID = ""
		lastSelectiveDefault = "include"
		treeRoots.Set(nil)
		expandedDirs.Clear()
		loadingDirs.Clear()
		selectedTreePath.Set("")
		selectiveDefaultDraft.Set("include")
		selectiveRules.Set(map[string]ipc.SelectiveRuleDTO{})
		selectiveDirty.Set(false)
		selectiveLoading.Set(false)
		selectiveRulesOK.Set(false)
		selectiveErr.Set("")
	}

	currentIgnoreScope := func() string {
		if ignoreScopeIdx.Peek() == 1 {
			if mid := strings.TrimSpace(selectedMappingID.Peek()); mid != "" {
				return mid
			}
		}
		return "global"
	}

	loadSelective := func(c *ui.Context, mapID string) {
		if vs.client == nil || mapID == "" || !vs.snapshot.Peek().Connected {
			clearSelectiveState()
			return
		}
		m, ok := findMapping(vs.snapshot.Peek(), mapID)
		if !ok {
			clearSelectiveState()
			return
		}
		initDef := normalizeSelectiveDefaultValue(m.SelectiveDefault)
		if loadedSelectiveMapID != mapID {
			loadedSelectiveMapID = ""
			treeRoots.Set(nil)
			selectiveRules.Set(map[string]ipc.SelectiveRuleDTO{})
			selectiveDirty.Set(false)
			selectiveDefaultDraft.Set(initDef)
			lastSelectiveDefault = initDef
		}
		expandedDirs.Clear()
		loadingDirs.Clear()
		selectedTreePath.Set("")
		rootPrefix := cleanRemoteRelPath(m.RemoteRoot)
		selLoadSeq++
		seq := selLoadSeq
		selectiveLoading.Set(true)
		selectiveErr.Set("")
		selectiveRulesOK.Set(false)

		go func() {
			entries, treeErr := vs.client.ListRemoteTree(context.Background(), ipc.RemoteListTreeParams{
				AccountID:       m.AccountID,
				RemoteDriveID:   m.RemoteDriveID,
				RemoteDriveType: m.RemoteDriveType,
				RemoteRootID:    m.RemoteRootID,
				Path:            rootPrefix,
				Recursive:       false,
			})
			rules, rulesErr := vs.client.GetSelectiveSync(context.Background(), mapID)
			c.Post(func() {
				if seq != selLoadSeq || selectedMappingID.Peek() != mapID {
					return
				}
				selectiveLoading.Set(false)
				if treeErr != nil {
					selectiveErr.Set(treeErr.Error())
				} else if rulesErr != nil {
					selectiveErr.Set(rulesErr.Error())
				}

				var extraPaths []string
				if rulesErr == nil {
					ruleMap := make(map[string]ipc.SelectiveRuleDTO, len(rules))
					extraPaths = make([]string, 0, len(rules))
					for _, r := range rules {
						rel := cleanRemoteRelPath(r.RelPath)
						if rel == "" {
							continue
						}
						r.RelPath = rel
						if r.Rule == "" {
							r.Rule = "include"
						}
						ruleMap[rel] = r
						extraPaths = append(extraPaths, rel)
					}
					selectiveRules.Set(ruleMap)
					selectiveDefaultDraft.Set(initDef)
					lastSelectiveDefault = initDef
					selectiveDirty.Set(false)
					selectiveRulesOK.Set(true)
					loadedSelectiveMapID = mapID
				}

				if treeErr == nil {
					mappedEntries := make([]ipc.RemoteTreeEntry, 0, len(entries))
					for _, e := range entries {
						rel, ok := stripRemoteRootPrefix(e.RelPath, rootPrefix)
						if !ok {
							continue
						}
						e.RelPath = rel
						mappedEntries = append(mappedEntries, e)
					}
					roots := mergeLazyTreeChildren(nil, "", mappedEntries, extraPaths)
					treeRoots.Set(roots)
					loadedSelectiveMapID = mapID
				}
			})
		}()
	}

	loadSelectiveChildren := func(c *ui.Context, mapID, relPath string) {
		if vs.client == nil || mapID == "" || relPath == "" {
			return
		}
		m, ok := findMapping(vs.snapshot.Peek(), mapID)
		if !ok {
			return
		}
		rootPrefix := cleanRemoteRelPath(m.RemoteRoot)
		targetPath := relPath
		if rootPrefix != "" {
			targetPath = rootPrefix + "/" + relPath
		}
		seq := selLoadSeq
		loadingDirs.Add(relPath)
		go func() {
			entries, err := vs.client.ListRemoteTree(context.Background(), ipc.RemoteListTreeParams{
				AccountID:       m.AccountID,
				RemoteDriveID:   m.RemoteDriveID,
				RemoteDriveType: m.RemoteDriveType,
				RemoteRootID:    m.RemoteRootID,
				Path:            targetPath,
				Recursive:       false,
			})
			c.Post(func() {
				if seq != selLoadSeq || selectedMappingID.Peek() != mapID {
					return
				}
				loadingDirs.Delete(relPath)
				if err != nil {
					selectiveErr.Set(err.Error())
					expandedDirs.Delete(relPath)
					return
				}
				mappedEntries := make([]ipc.RemoteTreeEntry, 0, len(entries))
				for _, e := range entries {
					rel, ok := stripRemoteRootPrefix(e.RelPath, rootPrefix)
					if !ok {
						continue
					}
					e.RelPath = rel
					mappedEntries = append(mappedEntries, e)
				}
				treeRoots.Set(mergeLazyTreeChildren(treeRoots.Peek(), relPath, mappedEntries, nil))
			})
		}()
	}

	applyIgnoreResult := func(scope string, res ipc.IgnoreGetResult) {
		ignoreText.Set(strings.Join(res.Patterns, "\n"))
		ignoreGlobalGitignore.Set(res.GlobalRespectGitignore)
		ignoreGlobalSyncignore.Set(res.GlobalRespectSyncignore)
		if scope == "global" {
			ignoreGitignoreEnabled.Set(res.RespectGitignore == "enabled")
			ignoreSyncignoreEnabled.Set(res.RespectSyncignore == "enabled")
		} else {
			gi := strings.TrimSpace(res.RespectGitignore)
			if gi == "" {
				gi = "inherit"
			}
			si := strings.TrimSpace(res.RespectSyncignore)
			if si == "" {
				si = "inherit"
			}
			ignoreGitignorePolicy.Set(gi)
			ignoreSyncignorePolicy.Set(si)
		}
		ignoreDirty.Set(false)
		ignoreLoadOK.Set(true)
	}

	loadIgnore := func(c *ui.Context, scope string) {
		if vs.client == nil || !vs.snapshot.Peek().Connected {
			ignLoadSeq++
			ignoreLoading.Set(false)
			ignoreLoadOK.Set(false)
			return
		}
		if scope == "global" {
			globalIgnoreLoaded = true
		}
		ignLoadSeq++
		seq := ignLoadSeq
		ignoreLoading.Set(true)
		ignoreErr.Set("")
		ignoreLoadOK.Set(false)
		go func() {
			res, err := vs.client.GetIgnoreRules(context.Background(), scope)
			c.Post(func() {
				if seq != ignLoadSeq || currentIgnoreScope() != scope {
					return
				}
				ignoreLoading.Set(false)
				if err != nil {
					ignoreErr.Set(err.Error())
					vs.setError(err.Error())
					return
				}
				applyIgnoreResult(scope, res)
			})
		}()
	}

	// Keep selected mapping valid when mappings load or change.
	ui.WatchFunc(func() struct {
		connected bool
		mapID     string
		count     int
	} {
		snap := vs.snapshot.Get()
		return struct {
			connected bool
			mapID     string
			count     int
		}{
			connected: snap.Connected,
			mapID:     selectedMappingID.Get(),
			count:     len(snap.Mappings),
		}
	}, func(curState, prevState struct {
		connected bool
		mapID     string
		count     int
	}) {
		snap := vs.snapshot.Peek()
		mapID := curState.mapID
		c := ui.Current()
		if !curState.connected {
			globalIgnoreLoaded = false
		}
		if curState.connected && !globalIgnoreLoaded && ignoreScopeIdx.Peek() == 0 {
			loadIgnore(c, "global")
		}
		if len(snap.Mappings) == 0 {
			if mapID != "" {
				selectedMappingID.Set("")
				return
			}
			if len(treeRoots.Peek()) > 0 || len(selectiveRules.Peek()) > 0 || selectiveDirty.Peek() || selectiveLoading.Peek() || selectiveRulesOK.Peek() || selectiveErr.Peek() != "" {
				clearSelectiveState()
			}
			if ignoreScopeIdx.Peek() == 1 {
				ignoreScopeIdx.Set(0)
				if curState.connected {
					loadIgnore(c, "global")
				}
			}
			return
		}
		if mapID == "" {
			selectedMappingID.Set(snap.Mappings[0].ID)
			return
		}
		if _, ok := findMapping(snap, mapID); !ok {
			selectedMappingID.Set(snap.Mappings[0].ID)
			return
		}
		if curState.connected && (curState.mapID != prevState.mapID || curState.connected != prevState.connected) {
			loadSelective(c, mapID)
			if ignoreScopeIdx.Peek() == 1 {
				loadIgnore(c, mapID)
			}
		}
	}, nil)

	ui.WatchFunc(func() []string {
		if !vs.snapshot.Get().Connected || len(treeRoots.Get()) == 0 {
			return nil
		}
		keys := expandedDirs.Keys()
		slices.Sort(keys)
		return keys
	}, func(keys, _ []string) {
		mapID := selectedMappingID.Peek()
		if mapID == "" || vs.client == nil {
			return
		}
		c := ui.Current()
		for _, rel := range keys {
			node := findRemoteTreeNode(treeRoots.Peek(), rel)
			if node == nil || !node.IsDir || node.Loaded || loadingDirs.PeekHas(rel) {
				continue
			}
			loadSelectiveChildren(c, mapID, rel)
		}
	}, slices.Equal)

	updateRule := func(relPath string, mutate func(*ipc.SelectiveRuleDTO)) {
		next := maps.Clone(selectiveRules.Peek())
		if next == nil {
			next = make(map[string]ipc.SelectiveRuleDTO)
		}
		r, ok := next[relPath]
		if !ok {
			defRule := "include"
			if !isNodeIncludedInDraft(relPath, selectiveDefaultDraft.Peek(), next) {
				defRule = "exclude"
			}
			r = ipc.SelectiveRuleDTO{
				RelPath: relPath,
				Rule:    defRule,
			}
		}
		mutate(&r)
		next[relPath] = r
		selectiveRules.Set(next)
		selectiveDirty.Set(true)
	}

	toggleIncluded := func(relPath string, inc bool) {
		next := maps.Clone(selectiveRules.Peek())
		if next == nil {
			next = make(map[string]ipc.SelectiveRuleDTO)
		}
		draftDef := selectiveDefaultDraft.Peek()
		if inc {
			r := next[relPath]
			r.RelPath = relPath
			r.Rule = "include"
			next[relPath] = r
		} else {
			r, hasExisting := next[relPath]
			if normalizeSelectiveDefaultValue(draftDef) == "exclude" && !hasIncludedAncestorRule(relPath, next) {
				if hasExisting && r.AutoSyncNewChildren {
					r.RelPath = relPath
					r.Rule = "exclude"
					next[relPath] = r
				} else {
					delete(next, relPath)
				}
			} else {
				r.RelPath = relPath
				r.Rule = "exclude"
				next[relPath] = r
			}
		}
		selectiveRules.Set(next)
		selectiveDirty.Set(true)
	}

	ui.ScrollView().Style(scrollAreaStyle).Children(func() {
		ui.Column().Style(scrollContentStyle).Children(func() {
			// Mapping selector bar.
			ui.Column().Style(cardStyle).Children(func() {
				ui.Row().Style(rowCenterStyle, s.Wrap(true)).Children(func() {
					ui.Text(func() string { return tr("rules.mapping") }).Style(sectionTitleStyle)
					ui.SelectNamed(selectedMappingID, func() []string {
						ms := vs.snapshot.Get().Mappings
						ids := make([]string, 0, len(ms))
						for _, m := range ms {
							ids = append(ids, m.ID)
						}
						return ids
					}, func(id string) string {
						snap := vs.snapshot.Get()
						if m, ok := findMapping(snap, id); ok {
							return mappingLabel(snap, m)
						}
						if id == "" {
							return tr("rules.no_mappings")
						}
						return id
					}).Label(func() string { return tr("rules.mapping") }).Disabled(func() bool {
						return len(vs.snapshot.Get().Mappings) == 0
					})
				})
			})

			// Selective Sync panel.
			ui.Column().Style(cardStyle).Children(func() {
				ui.Row().Style(rowCenterStyle, s.Wrap(true)).Children(func() {
					ui.Text(func() string { return tr("rules.selective.title") }).Style(sectionTitleStyle)
					ui.Show(selectiveDirty.Get, func() {
						ui.Text(func() string { return tr("rules.unsaved") }).Style(dirtyBadgeStyle)
					})
					ui.Spacer()
					ui.Button(func() string { return tr("action.reload") }).Label(func() string { return tr("rules.selective.reload_label") }).Disabled(func() bool {
						return vs.client == nil || !vs.snapshot.Get().Connected || selectedMappingID.Get() == "" || selectiveLoading.Get()
					}).OnClick(func() {
						loadSelective(ui.Current(), selectedMappingID.Peek())
					})
					ui.PrimaryButton(func() string { return tr("rules.selective.save") }).Disabled(func() bool {
						return vs.client == nil || !vs.snapshot.Get().Connected || selectedMappingID.Get() == "" || selectiveLoading.Get() || !selectiveRulesOK.Get() || vs.busy.Get()
					}).OnClick(func() {
						if vs.client == nil {
							return
						}
						mapID := selectedMappingID.Peek()
						if mapID == "" {
							return
						}
						rules := sortedSelectiveRules(selectiveRules.Peek())
						selDef := normalizeSelectiveDefaultValue(selectiveDefaultDraft.Peek())
						c := ui.Current()
						selLoadSeq++
						saveSeq := selLoadSeq
						selectiveErr.Set("")
						vs.runAsync(c, func(ctx context.Context) error {
							updated, err := vs.client.UpdateMapping(ctx, ipc.MappingUpdateParams{
								MappingID:        mapID,
								SelectiveDefault: &selDef,
								SelectiveRules:   &rules,
							})
							if err != nil {
								c.Post(func() {
									if saveSeq != selLoadSeq || selectedMappingID.Peek() != mapID {
										return
									}
									selectiveErr.Set(err.Error())
								})
								return err
							}
							c.Post(func() {
								if saveSeq != selLoadSeq || selectedMappingID.Peek() != mapID {
									return
								}
								savedDef := normalizeSelectiveDefaultValue(updated.SelectiveDefault)
								next := make(map[string]ipc.SelectiveRuleDTO, len(rules))
								for _, r := range rules {
									rel := cleanRemoteRelPath(r.RelPath)
									if rel == "" {
										continue
									}
									r.RelPath = rel
									next[rel] = r
								}
								selectiveDefaultDraft.Set(savedDef)
								lastSelectiveDefault = savedDef
								selectiveRules.Set(next)
								selectiveDirty.Set(false)
								selectiveRulesOK.Set(true)
								loadedSelectiveMapID = mapID
							})
							return nil
						}, func() {
							vs.setInfo(tr("rules.selective.saved"))
						})
					})
				})

				ui.Show(func() bool {
					return selectedMappingID.Get() != ""
				}, func() {
					ui.Column().Style(s.Gap(4)).Children(func() {
						ui.Row().Style(rowCenterStyle, s.Wrap(true)).Children(func() {
							ui.Text(func() string { return tr("rules.selective.default_mode_label") }).Style(fieldLabelStyle)
							ui.SelectNamed(selectiveDefaultDraft, selectiveDefaults, friendlySelectiveDefault).Label(func() string {
								return tr("rules.selective.default_mode_label")
							}).Disabled(func() bool {
								return vs.client == nil || !vs.snapshot.Get().Connected || selectiveLoading.Get() || !selectiveRulesOK.Get() || vs.busy.Get()
							}).OnChange(func() {
								nextDef := normalizeSelectiveDefaultValue(selectiveDefaultDraft.Peek())
								nextRules := switchSelectiveDefaultDraft(lastSelectiveDefault, nextDef, treeRoots.Peek(), selectiveRules.Peek())
								lastSelectiveDefault = nextDef
								selectiveRules.Set(nextRules)
								selectiveDirty.Set(true)
							})
						})
						ui.Text(func() string {
							if selectiveDefaultDraft.Get() == "exclude" {
								return tr("rules.selective.guidance_exclude")
							}
							return tr("rules.selective.guidance_include")
						}).Style(smallMutedStyle)
					})
				})

				ui.Show(func() bool {
					return selectiveErr.Get() != ""
				}, func() {
					ui.Row().Style(bannerErrStyle).Children(func() {
						ui.Text(func() string { return selectiveErr.Get() }).Style(errorTextStyle, s.Grow(1), s.MinWidth(0))
					})
				})

				ui.Show(selectiveLoading.Get, func() {
					ui.Text(func() string { return tr("rules.selective.loading") }).Style(mutedStyle)
				}, func() {
					ui.Show(func() bool {
						return len(treeRoots.Get()) > 0
					}, func() {
						ui.Tree(treeRoots,
							func(n *remoteTreeNode) string { return n.RelPath },
							func(n *remoteTreeNode) []*remoteTreeNode {
								if !n.IsDir {
									return nil
								}
								return n.Children
							},
							func(n *remoteTreeNode, _ ui.TreeRow) {
								initRules := selectiveRules.Peek()
								initDef := selectiveDefaultDraft.Peek()
								included := ui.NewSignal(isNodeIncludedInDraft(n.RelPath, initDef, initRules))
								autoChildren := ui.NewSignal(initRules[n.RelPath].AutoSyncNewChildren)

								ui.WatchFunc(func() struct {
									included bool
									auto     bool
								} {
									rules := selectiveRules.Get()
									def := selectiveDefaultDraft.Get()
									return struct {
										included bool
										auto     bool
									}{
										included: isNodeIncludedInDraft(n.RelPath, def, rules),
										auto:     rules[n.RelPath].AutoSyncNewChildren,
									}
								}, func(st, _ struct {
									included bool
									auto     bool
								}) {
									included.Set(st.included)
									autoChildren.Set(st.auto)
								}, nil)

								ui.Row().Style(rowCenterStyle, s.Grow(1), s.MinWidth(0)).Children(func() {
									ui.Checkbox(included, n.Name).Label(func() string {
										return trf("rules.selective.include_label", map[string]any{"path": n.RelPath})
									}).OnChange(func() {
										toggleIncluded(n.RelPath, included.Peek())
									})
									if n.IsDir {
										ui.Text(func() string { return tr("rules.selective.kind_folder") }).Style(badgePillStyle)
									} else {
										ui.Text(func() string {
											return trf("rules.selective.kind_file", map[string]any{"size": formatBytes(n.Size)})
										}).Style(smallMutedStyle)
									}
									ui.Text(func() string {
										if included.Get() {
											return tr("rules.selective.rule_include")
										}
										return tr("rules.selective.rule_exclude")
									}).Style(s.Dynamic(func() s.Attr {
										if included.Get() {
											return badgePillStyle
										}
										return backupBadgeStyle
									}))
									if n.IsDir {
										ui.Show(func() bool { return loadingDirs.Has(n.RelPath) }, func() {
											ui.Text(func() string { return tr("rules.selective.loading_children") }).Style(smallMutedStyle)
										})
									}
									ui.Spacer()
									if n.IsDir {
										ui.Checkbox(autoChildren, tr("rules.selective.auto_sync_new_children")).Label(func() string {
											return trf("rules.selective.auto_sync_label", map[string]any{"path": n.RelPath})
										}).OnChange(func() {
											val := autoChildren.Peek()
											updateRule(n.RelPath, func(r *ipc.SelectiveRuleDTO) {
												r.AutoSyncNewChildren = val
											})
										})
									}
								})
							},
						).Expanded(expandedDirs).
							Select(selectedTreePath).
							RowLabel(func(n *remoteTreeNode) string { return n.Name }).
							RowHeight(34).
							Label(func() string { return tr("rules.selective.tree_label") }).
							Style(s.Height(210), s.BorderWidth(1), s.BorderColor(s.Palette.Border), s.Radius(6))
					}, func() {
						ui.Text(func() string {
							if selectedMappingID.Get() == "" {
								return tr("rules.selective.empty_no_mapping")
							}
							return tr("rules.selective.empty_no_folders")
						}).Style(mutedStyle)
					})
				})
			})

			// Ignore Rules panel.
			ui.Column().Style(cardStyle).Children(func() {
				ui.Row().Style(rowCenterStyle, s.Wrap(true)).Children(func() {
					ui.Text(func() string { return tr("rules.ignore.title") }).Style(sectionTitleStyle)
					ui.Show(ignoreDirty.Get, func() {
						ui.Text(func() string { return tr("rules.unsaved") }).Style(dirtyBadgeStyle)
					})
					ui.Spacer()
					seg := ui.Segmented(ignoreScopeIdx, tr("rules.ignore.scope_global"), tr("rules.ignore.scope_mapping"))
					seg.Choice(1).Disabled(func() bool {
						return selectedMappingID.Get() == ""
					})
					seg.Label(func() string { return tr("rules.ignore.scope_label") }).OnChange(func() {
						loadIgnore(ui.Current(), currentIgnoreScope())
					})
				})

				ui.Show(func() bool {
					return ignoreErr.Get() != ""
				}, func() {
					ui.Row().Style(bannerErrStyle).Children(func() {
						ui.Text(func() string { return ignoreErr.Get() }).Style(errorTextStyle, s.Grow(1), s.MinWidth(0))
					})
				})

				ignoreControlsDisabled := func() bool {
					return vs.client == nil || !vs.snapshot.Get().Connected || ignoreLoading.Get() || !ignoreLoadOK.Get() || vs.busy.Get()
				}
				friendlyIgnoreOption := func(globalOn *ui.Signal[bool]) func(string) string {
					return func(val string) string {
						switch val {
						case "enabled":
							return tr("rules.ignore.option_enabled")
						case "disabled":
							return tr("rules.ignore.option_disabled")
						default:
							st := tr("rules.ignore.option_disabled")
							if globalOn.Get() {
								st = tr("rules.ignore.option_enabled")
							}
							return trf("rules.ignore.option_inherit", map[string]any{"state": st})
						}
					}
				}
				renderGlobalOption := func(sig *ui.Signal[bool], titleKey, labelKey, descKey string) {
					ui.Column().Style(listItemStyle, s.Padding(6, 10), s.Gap(2)).Children(func() {
						ui.Row().Style(rowCenterStyle).Children(func() {
							ui.Checkbox(sig, "").
								Label(func() string { return tr(labelKey) }).
								Disabled(ignoreControlsDisabled).
								OnChange(func() {
									ignoreDirty.Set(true)
								})
							ui.Text(func() string { return tr(titleKey) }).Style(bodyStrongStyle, s.Grow(1), s.MinWidth(0))
						})
						ui.Text(func() string { return tr(descKey) }).Style(smallMutedStyle)
					})
				}
				renderMappingOption := func(policySig *ui.Signal[string], globalSig *ui.Signal[bool], titleKey, labelKey, descKey string) {
					ui.Column().Style(listItemStyle, s.Padding(6, 10), s.Gap(2)).Children(func() {
						ui.Row().Style(rowCenterStyle, s.Wrap(true)).Children(func() {
							ui.Text(func() string { return tr(titleKey) }).Style(bodyStrongStyle, s.Grow(1), s.MinWidth(0))
							ui.SelectNamed(policySig, mappingIgnoreOptionChoices, friendlyIgnoreOption(globalSig)).
								Label(func() string { return tr(labelKey) }).
								Disabled(ignoreControlsDisabled).
								OnChange(func() {
									ignoreDirty.Set(true)
								})
						})
						ui.Text(func() string { return tr(descKey) }).Style(smallMutedStyle)
					})
				}

				ui.Show(func() bool {
					return ignoreScopeIdx.Get() == 0
				}, func() {
					ui.Column().Style(sectionStyle).Children(func() {
						renderGlobalOption(
							ignoreGitignoreEnabled,
							"rules.ignore.option_gitignore_title",
							"rules.ignore.option_gitignore_label",
							"rules.ignore.option_gitignore_desc",
						)
						renderGlobalOption(
							ignoreSyncignoreEnabled,
							"rules.ignore.option_syncignore_title",
							"rules.ignore.option_syncignore_label",
							"rules.ignore.option_syncignore_desc",
						)
					})
				}, func() {
					ui.Column().Style(sectionStyle).Children(func() {
						renderMappingOption(
							ignoreGitignorePolicy,
							ignoreGlobalGitignore,
							"rules.ignore.option_gitignore_title",
							"rules.ignore.option_gitignore_label",
							"rules.ignore.option_gitignore_desc",
						)
						renderMappingOption(
							ignoreSyncignorePolicy,
							ignoreGlobalSyncignore,
							"rules.ignore.option_syncignore_title",
							"rules.ignore.option_syncignore_label",
							"rules.ignore.option_syncignore_desc",
						)
					})
				})

				ui.Text(func() string {
					if ignoreScopeIdx.Get() == 1 && selectedMappingID.Get() != "" {
						return tr("rules.ignore.patterns_hint_mapping")
					}
					return tr("rules.ignore.patterns_hint_global")
				}).Style(smallMutedStyle)

				ui.TextArea(ignoreText).
					Label(func() string { return tr("rules.ignore.patterns_label") }).
					Placeholder("*.tmp\nnode_modules/\n!important.tmp").
					Style(s.Width(s.Fill), s.MinHeight(96), s.MaxHeight(220)).
					OnChange(func() {
						ignoreDirty.Set(true)
					})

				ui.Row().Style(rowCenterStyle, s.Justify(s.End)).Children(func() {
					ui.Text(func() string {
						scope := "global"
						if ignoreScopeIdx.Get() == 1 && selectedMappingID.Get() != "" {
							scope = selectedMappingID.Get()
						} else {
							scope = tr("rules.ignore.scope_global")
							if currentUILocale() == LocaleEn {
								scope = "global"
							}
						}
						return trf("rules.ignore.scope_value", map[string]any{"scope": scope})
					}).Style(smallMutedStyle)
					ui.Spacer()
					ui.Button(func() string { return tr("action.reload") }).Label(func() string { return tr("rules.ignore.reload_label") }).Disabled(func() bool {
						return vs.client == nil || !vs.snapshot.Get().Connected || ignoreLoading.Get()
					}).OnClick(func() {
						loadIgnore(ui.Current(), currentIgnoreScope())
					})
					ui.PrimaryButton(func() string { return tr("rules.ignore.save") }).Disabled(ignoreControlsDisabled).OnClick(func() {
						if vs.client == nil {
							return
						}
						scope := currentIgnoreScope()
						patterns := parseIgnoreLines(ignoreText.Peek())
						var giVal, siVal string
						if scope == "global" {
							if ignoreGitignoreEnabled.Peek() {
								giVal = "enabled"
							} else {
								giVal = "disabled"
							}
							if ignoreSyncignoreEnabled.Peek() {
								siVal = "enabled"
							} else {
								siVal = "disabled"
							}
						} else {
							giVal = ignoreGitignorePolicy.Peek()
							if giVal == "" {
								giVal = "inherit"
							}
							siVal = ignoreSyncignorePolicy.Peek()
							if siVal == "" {
								siVal = "inherit"
							}
						}
						c := ui.Current()
						ignLoadSeq++
						saveSeq := ignLoadSeq
						ignoreErr.Set("")
						vs.runAsync(c, func(ctx context.Context) error {
							saved, err := vs.client.SetIgnoreRules(ctx, ipc.IgnoreSetParams{
								Scope:             scope,
								Patterns:          patterns,
								RespectGitignore:  &giVal,
								RespectSyncignore: &siVal,
							})
							if err != nil {
								c.Post(func() {
									if saveSeq != ignLoadSeq || currentIgnoreScope() != scope {
										return
									}
									ignoreErr.Set(err.Error())
								})
								return err
							}
							c.Post(func() {
								if saveSeq != ignLoadSeq || currentIgnoreScope() != scope {
									return
								}
								applyIgnoreResult(scope, saved)
							})
							return nil
						}, func() {
							vs.setInfo(tr("rules.ignore.saved"))
						})
					})
				})
			})
		})
	})
}

func stripRemoteRootPrefix(raw, root string) (string, bool) {
	rel := cleanRemoteRelPath(raw)
	if rel == "" {
		return "", false
	}
	root = cleanRemoteRelPath(root)
	if root == "" {
		return rel, true
	}
	if rel == root {
		return "", false
	}
	prefix := root + "/"
	if !strings.HasPrefix(rel, prefix) {
		return "", false
	}
	return strings.TrimPrefix(rel, prefix), true
}

func cloneTreeNodes(nodes []*remoteTreeNode, byPath map[string]*remoteTreeNode) []*remoteTreeNode {
	if nodes == nil {
		return nil
	}
	out := make([]*remoteTreeNode, len(nodes))
	for i, n := range nodes {
		cp := *n
		cp.Children = cloneTreeNodes(n.Children, byPath)
		if cp.IsDir && cp.Children == nil {
			cp.Children = []*remoteTreeNode{}
		}
		byPath[cp.RelPath] = &cp
		out[i] = &cp
	}
	return out
}

func sortRemoteTreeNodes(nodes []*remoteTreeNode) {
	slices.SortFunc(nodes, func(a, b *remoteTreeNode) int {
		if a.IsDir != b.IsDir {
			if a.IsDir {
				return -1
			}
			return 1
		}
		return strings.Compare(strings.ToLower(a.Name), strings.ToLower(b.Name))
	})
	for _, n := range nodes {
		if len(n.Children) > 0 {
			sortRemoteTreeNodes(n.Children)
		}
	}
}

func mergeLazyTreeChildren(
	existing []*remoteTreeNode,
	parentRel string,
	entries []ipc.RemoteTreeEntry,
	extraPaths []string,
) []*remoteTreeNode {
	byPath := make(map[string]*remoteTreeNode)
	roots := cloneTreeNodes(existing, byPath)
	parentRel = cleanRemoteRelPath(parentRel)

	attachNode := func(node *remoteTreeNode, parent *remoteTreeNode) {
		if parent != nil {
			parent.Children = append(parent.Children, node)
			return
		}
		roots = append(roots, node)
	}

	ensureDirNode := func(raw string) *remoteTreeNode {
		rel := cleanRemoteRelPath(raw)
		if rel == "" {
			return nil
		}
		parts := strings.Split(rel, "/")
		curr := ""
		var parent *remoteTreeNode
		for _, part := range parts {
			if part == "" {
				continue
			}
			if curr == "" {
				curr = part
			} else {
				curr = curr + "/" + part
			}
			node, ok := byPath[curr]
			if !ok {
				node = &remoteTreeNode{
					RelPath:  curr,
					Name:     part,
					IsDir:    true,
					Children: []*remoteTreeNode{},
				}
				byPath[curr] = node
				attachNode(node, parent)
			} else if !node.IsDir {
				node.IsDir = true
				if node.Children == nil {
					node.Children = []*remoteTreeNode{}
				}
			}
			parent = node
		}
		return parent
	}

	upsertEntry := func(e ipc.RemoteTreeEntry) {
		rel := cleanRemoteRelPath(e.RelPath)
		if rel == "" {
			return
		}
		if parentRel != "" {
			if rel == parentRel || !strings.HasPrefix(rel, parentRel+"/") {
				return
			}
		}
		var parent *remoteTreeNode
		if parentPath := parentRemoteRelPath(rel); parentPath != "" {
			parent = ensureDirNode(parentPath)
		}
		if node, ok := byPath[rel]; ok {
			node.Size = e.Size
			node.ReadOnly = e.ReadOnly
			if e.IsDir && !node.IsDir {
				node.IsDir = true
				if node.Children == nil {
					node.Children = []*remoteTreeNode{}
				}
			}
			return
		}
		var kids []*remoteTreeNode
		if e.IsDir {
			kids = []*remoteTreeNode{}
		}
		node := &remoteTreeNode{
			RelPath:  rel,
			Name:     path.Base(rel),
			IsDir:    e.IsDir,
			Size:     e.Size,
			ReadOnly: e.ReadOnly,
			Children: kids,
		}
		byPath[rel] = node
		attachNode(node, parent)
	}

	for _, e := range entries {
		upsertEntry(e)
	}
	if parentRel != "" {
		if parentNode := ensureDirNode(parentRel); parentNode != nil {
			parentNode.Loaded = true
		}
	}

	for _, ep := range extraPaths {
		rel := cleanRemoteRelPath(ep)
		if rel == "" {
			continue
		}
		if _, ok := byPath[rel]; ok {
			continue
		}
		var parent *remoteTreeNode
		if parentPath := parentRemoteRelPath(rel); parentPath != "" {
			parent = ensureDirNode(parentPath)
		}
		node := &remoteTreeNode{
			RelPath:  rel,
			Name:     path.Base(rel),
			IsDir:    false,
			Children: nil,
		}
		byPath[rel] = node
		attachNode(node, parent)
	}

	sortRemoteTreeNodes(roots)
	return roots
}

func sortedSelectiveRules(m map[string]ipc.SelectiveRuleDTO) []ipc.SelectiveRuleDTO {
	out := make([]ipc.SelectiveRuleDTO, 0, len(m))
	for _, r := range m {
		if r.RelPath == "" {
			continue
		}
		out = append(out, r)
	}
	slices.SortFunc(out, func(a, b ipc.SelectiveRuleDTO) int {
		return strings.Compare(a.RelPath, b.RelPath)
	})
	return out
}

func parseIgnoreLines(raw string) []string {
	raw = strings.ReplaceAll(raw, "\r\n", "\n")
	raw = strings.ReplaceAll(raw, "\r", "\n")
	if strings.TrimSpace(raw) == "" {
		return []string{}
	}
	lines := strings.Split(raw, "\n")
	out := make([]string, 0, len(lines))
	for _, line := range lines {
		line = strings.TrimRight(line, "\r")
		if strings.TrimSpace(line) == "" {
			continue
		}
		out = append(out, line)
	}
	return out
}
