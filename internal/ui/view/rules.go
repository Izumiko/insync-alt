package view

import (
	"context"
	"maps"
	"slices"
	"strings"

	s "github.com/egoist/mygo/style"
	"github.com/egoist/mygo/ui"

	"insync-alt/pkg/ipc"
)

type remoteDirNode struct {
	RelPath  string
	Name     string
	Children []*remoteDirNode
}

func renderRulesTab(vs *viewState) {
	initSnap := vs.snapshot.Peek()
	initMapID := ""
	if len(initSnap.Mappings) > 0 {
		initMapID = initSnap.Mappings[0].ID
	}

	selectedMappingID := ui.NewSignal(initMapID)

	// Selective sync state.
	treeRoots := ui.NewSignalFunc([]*remoteDirNode(nil), nil)
	expandedDirs := ui.NewSet[string]()
	selectiveRules := ui.NewSignalFunc(map[string]ipc.SelectiveRuleDTO{}, nil)
	selectiveDirty := ui.NewSignal(false)
	selectiveLoading := ui.NewSignal(false)
	selectiveErr := ui.NewSignal("")

	// Ignore rules state.
	ignoreScopeIdx := ui.NewSignal(0) // 0 = global, 1 = selected mapping
	ignoreText := ui.NewSignal("")
	ignoreDirty := ui.NewSignal(false)
	ignoreLoading := ui.NewSignal(false)
	ignoreErr := ui.NewSignal("")

	selLoadSeq := 0
	ignLoadSeq := 0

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
			treeRoots.Set(nil)
			selectiveRules.Set(map[string]ipc.SelectiveRuleDTO{})
			selectiveDirty.Set(false)
			return
		}
		m, ok := findMapping(vs.snapshot.Peek(), mapID)
		if !ok {
			treeRoots.Set(nil)
			return
		}
		selLoadSeq++
		seq := selLoadSeq
		selectiveLoading.Set(true)
		selectiveErr.Set("")

		go func() {
			entries, treeErr := vs.client.ListRemoteTree(context.Background(), ipc.RemoteListTreeParams{
				AccountID:     m.AccountID,
				RemoteDriveID: m.RemoteDriveID,
				Path:          "",
				Recursive:     true,
			})
			rules, rulesErr := vs.client.GetSelectiveSync(context.Background(), mapID)
			c.Post(func() {
				if seq != selLoadSeq {
					return
				}
				selectiveLoading.Set(false)
				if treeErr != nil {
					selectiveErr.Set(treeErr.Error())
				} else if rulesErr != nil {
					selectiveErr.Set(rulesErr.Error())
				}

				ruleMap := make(map[string]ipc.SelectiveRuleDTO, len(rules))
				extraPaths := make([]string, 0, len(rules))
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
				roots := buildRemoteDirTree(entries, extraPaths)
				treeRoots.Set(roots)
				for _, root := range roots {
					expandedDirs.Add(root.RelPath)
				}
				selectiveRules.Set(ruleMap)
				selectiveDirty.Set(false)
			})
		}()
	}

	loadIgnore := func(c *ui.Context, scope string) {
		if vs.client == nil || !vs.snapshot.Peek().Connected {
			return
		}
		ignLoadSeq++
		seq := ignLoadSeq
		ignoreLoading.Set(true)
		ignoreErr.Set("")
		go func() {
			patterns, err := vs.client.GetIgnoreRules(context.Background(), scope)
			c.Post(func() {
				if seq != ignLoadSeq {
					return
				}
				ignoreLoading.Set(false)
				if err != nil {
					ignoreErr.Set(err.Error())
					vs.setError(err.Error())
					return
				}
				ignoreText.Set(strings.Join(patterns, "\n"))
				ignoreDirty.Set(false)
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
		if mapID == "" && len(snap.Mappings) > 0 {
			selectedMappingID.Set(snap.Mappings[0].ID)
			return
		}
		if mapID != "" && len(snap.Mappings) > 0 {
			if _, ok := findMapping(snap, mapID); !ok {
				selectedMappingID.Set(snap.Mappings[0].ID)
				return
			}
		}
		if curState.connected && (curState.mapID != prevState.mapID || curState.connected != prevState.connected) {
			c := ui.Current()
			if mapID != "" {
				loadSelective(c, mapID)
			}
			if ignoreScopeIdx.Peek() == 1 && mapID != "" {
				loadIgnore(c, mapID)
			} else if ignoreScopeIdx.Peek() == 0 && curState.connected != prevState.connected {
				loadIgnore(c, "global")
			}
		}
	}, nil)

	updateRule := func(relPath string, mutate func(*ipc.SelectiveRuleDTO)) {
		next := maps.Clone(selectiveRules.Peek())
		if next == nil {
			next = make(map[string]ipc.SelectiveRuleDTO)
		}
		r, ok := next[relPath]
		if !ok {
			r = ipc.SelectiveRuleDTO{
				RelPath: relPath,
				Rule:    "include",
			}
		}
		mutate(&r)
		next[relPath] = r
		selectiveRules.Set(next)
		selectiveDirty.Set(true)
	}

	ui.ScrollView().Style(scrollAreaStyle).Children(func() {
		ui.Column().Style(scrollContentStyle).Children(func() {
			// Mapping selector bar.
			ui.Column().Style(cardStyle).Children(func() {
				ui.Row().Style(rowCenterStyle, s.Wrap(true)).Children(func() {
					ui.Text("Mapping").Style(sectionTitleStyle)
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
							return "No mappings"
						}
						return id
					}).Label("Mapping").Disabled(func() bool {
						return len(vs.snapshot.Get().Mappings) == 0
					})
				})
			})

			// Selective Sync panel.
			ui.Column().Style(cardStyle).Children(func() {
				ui.Row().Style(rowCenterStyle, s.Wrap(true)).Children(func() {
					ui.Text("Selective Sync").Style(sectionTitleStyle)
					ui.Show(selectiveDirty.Get, func() {
						ui.Text("Unsaved changes").Style(dirtyBadgeStyle)
					})
					ui.Spacer()
					ui.Button("Reload").Label("Reload Selective Sync").Disabled(func() bool {
						return vs.client == nil || !vs.snapshot.Get().Connected || selectedMappingID.Get() == "" || selectiveLoading.Get()
					}).OnClick(func() {
						loadSelective(ui.Current(), selectedMappingID.Peek())
					})
					ui.PrimaryButton("Save Selective Rules").Disabled(func() bool {
						return vs.client == nil || !vs.snapshot.Get().Connected || selectedMappingID.Get() == "" || vs.busy.Get()
					}).OnClick(func() {
						if vs.client == nil {
							return
						}
						mapID := selectedMappingID.Peek()
						if mapID == "" {
							return
						}
						rules := sortedSelectiveRules(selectiveRules.Peek())
						c := ui.Current()
						selectiveErr.Set("")
						vs.runAsync(c, func(ctx context.Context) error {
							saved, err := vs.client.SetSelectiveSync(ctx, mapID, rules)
							if err != nil {
								c.Post(func() {
									selectiveErr.Set(err.Error())
								})
								return err
							}
							c.Post(func() {
								next := make(map[string]ipc.SelectiveRuleDTO, len(saved))
								for _, r := range saved {
									rel := cleanRemoteRelPath(r.RelPath)
									if rel == "" {
										continue
									}
									r.RelPath = rel
									next[rel] = r
								}
								selectiveRules.Set(next)
								selectiveDirty.Set(false)
							})
							return nil
						}, func() {
							vs.setInfo("Selective sync rules saved.")
						})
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
					ui.Text("Loading remote folder tree…").Style(mutedStyle)
				}, func() {
					ui.Show(func() bool {
						return len(treeRoots.Get()) > 0
					}, func() {
						ui.Tree(treeRoots,
							func(n *remoteDirNode) string { return n.RelPath },
							func(n *remoteDirNode) []*remoteDirNode { return n.Children },
							func(n *remoteDirNode, _ ui.TreeRow) {
								initRule := selectiveRules.Peek()[n.RelPath]
								included := ui.NewSignal(initRule.Rule != "exclude")
								autoChildren := ui.NewSignal(initRule.AutoSyncNewChildren)

								ui.Watch(func() ipc.SelectiveRuleDTO {
									return selectiveRules.Get()[n.RelPath]
								}, func(r, _ ipc.SelectiveRuleDTO) {
									included.Set(r.Rule != "exclude")
									autoChildren.Set(r.AutoSyncNewChildren)
								})

								ui.Row().Style(rowCenterStyle, s.Grow(1), s.MinWidth(0)).Children(func() {
									ui.Checkbox(included, n.Name).Label("Include " + n.RelPath).OnChange(func() {
										inc := included.Peek()
										updateRule(n.RelPath, func(r *ipc.SelectiveRuleDTO) {
											if inc {
												r.Rule = "include"
											} else {
												r.Rule = "exclude"
											}
										})
									})
									ui.Text(func() string {
										if included.Get() {
											return "include"
										}
										return "exclude"
									}).Style(s.Dynamic(func() s.Attr {
										if included.Get() {
											return badgePillStyle
										}
										return backupBadgeStyle
									}))
									ui.Spacer()
									ui.Checkbox(autoChildren, "auto_sync_new_children").Label("auto_sync_new_children " + n.RelPath).OnChange(func() {
										val := autoChildren.Peek()
										updateRule(n.RelPath, func(r *ipc.SelectiveRuleDTO) {
											r.AutoSyncNewChildren = val
										})
									})
								})
							},
						).Expanded(expandedDirs).
							RowLabel(func(n *remoteDirNode) string { return n.Name }).
							RowHeight(34).
							Label("Remote Folders").
							Style(s.Height(220), s.BorderWidth(1), s.BorderColor(s.Palette.Border), s.Radius(6))
					}, func() {
						ui.Text(func() string {
							if selectedMappingID.Get() == "" {
								return "Create or select a mapping to edit selective sync rules."
							}
							return "No remote subfolders found."
						}).Style(mutedStyle)
					})
				})
			})

			// Ignore Rules panel.
			ui.Column().Style(cardStyle).Children(func() {
				ui.Row().Style(rowCenterStyle, s.Wrap(true)).Children(func() {
					ui.Text("Ignore Rules").Style(sectionTitleStyle)
					ui.Show(ignoreDirty.Get, func() {
						ui.Text("Unsaved changes").Style(dirtyBadgeStyle)
					})
					ui.Spacer()
					seg := ui.Segmented(ignoreScopeIdx, "Global", "Selected Mapping")
					seg.Choice(1).Disabled(func() bool {
						return selectedMappingID.Get() == ""
					})
					seg.Label("Ignore Scope").OnChange(func() {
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

				ui.TextArea(ignoreText).
					Label("Ignore Patterns").
					Placeholder("*.tmp\nnode_modules/\n!important.tmp").
					Style(s.Width(s.Fill), s.MinHeight(120), s.MaxHeight(240)).
					OnChange(func() {
						ignoreDirty.Set(true)
					})

				ui.Row().Style(rowCenterStyle, s.Justify(s.End)).Children(func() {
					ui.Text(func() string {
						if ignoreScopeIdx.Get() == 1 && selectedMappingID.Get() != "" {
							return "Scope: " + selectedMappingID.Get()
						}
						return "Scope: global"
					}).Style(smallMutedStyle)
					ui.Spacer()
					ui.Button("Reload").Label("Reload Ignore Rules").Disabled(func() bool {
						return vs.client == nil || !vs.snapshot.Get().Connected || ignoreLoading.Get()
					}).OnClick(func() {
						loadIgnore(ui.Current(), currentIgnoreScope())
					})
					ui.PrimaryButton("Save Ignore Rules").Disabled(func() bool {
						return vs.client == nil || !vs.snapshot.Get().Connected || vs.busy.Get()
					}).OnClick(func() {
						if vs.client == nil {
							return
						}
						scope := currentIgnoreScope()
						patterns := parseIgnoreLines(ignoreText.Peek())
						c := ui.Current()
						ignoreErr.Set("")
						vs.runAsync(c, func(ctx context.Context) error {
							saved, err := vs.client.SetIgnoreRules(ctx, scope, patterns)
							if err != nil {
								c.Post(func() {
									ignoreErr.Set(err.Error())
								})
								return err
							}
							c.Post(func() {
								ignoreText.Set(strings.Join(saved, "\n"))
								ignoreDirty.Set(false)
							})
							return nil
						}, func() {
							vs.setInfo("Ignore rules saved.")
						})
					})
				})
			})
		})
	})
}

func buildRemoteDirTree(entries []ipc.RemoteTreeEntry, extraPaths []string) []*remoteDirNode {
	byPath := make(map[string]*remoteDirNode)
	ensureNode := func(raw string) *remoteDirNode {
		rel := cleanRemoteRelPath(raw)
		if rel == "" {
			return nil
		}
		parts := strings.Split(rel, "/")
		curr := ""
		var parent *remoteDirNode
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
				node = &remoteDirNode{
					RelPath: curr,
					Name:    part,
				}
				byPath[curr] = node
				if parent != nil {
					parent.Children = append(parent.Children, node)
				}
			}
			parent = node
		}
		return parent
	}

	for _, e := range entries {
		if e.IsDir {
			ensureNode(e.RelPath)
		}
	}
	for _, p := range extraPaths {
		ensureNode(p)
	}

	var roots []*remoteDirNode
	for rel, node := range byPath {
		if !strings.Contains(rel, "/") {
			roots = append(roots, node)
		}
	}
	var sortTree func([]*remoteDirNode)
	sortTree = func(nodes []*remoteDirNode) {
		slices.SortFunc(nodes, func(a, b *remoteDirNode) int {
			return strings.Compare(strings.ToLower(a.Name), strings.ToLower(b.Name))
		})
		for _, n := range nodes {
			sortTree(n.Children)
		}
	}
	sortTree(roots)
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
