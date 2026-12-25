package view

import (
	"context"
	"encoding/json"
	"io/fs"
	"net"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/egoist/mygo/ui"

	"insync-alt/internal/ui/ipcclient"
	"insync-alt/pkg/ipc"
)

func loadLocaleKeys(t *testing.T, path string) map[string]string {
	t.Helper()
	raw, err := fs.ReadFile(localeFiles, path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	var parsed map[string]string
	if err := json.Unmarshal(raw, &parsed); err != nil {
		t.Fatalf("parse %s: %v", path, err)
	}
	out := make(map[string]string, len(parsed))
	for k, v := range parsed {
		if strings.HasPrefix(k, "@") {
			continue
		}
		out[k] = v
	}
	return out
}

func TestI18nCatalogCompleteness(t *testing.T) {
	en := loadLocaleKeys(t, "locales/en.json")
	zh := loadLocaleKeys(t, "locales/zh-Hans.json")

	for k, v := range en {
		if strings.TrimSpace(v) == "" {
			t.Errorf("en.json key %q has empty translation", k)
		}
		if _, ok := zh[k]; !ok {
			t.Errorf("zh-Hans.json missing key %q", k)
		}
	}
	for k, v := range zh {
		if strings.TrimSpace(v) == "" {
			t.Errorf("zh-Hans.json key %q has empty translation", k)
		}
		if _, ok := en[k]; !ok {
			t.Errorf("en.json missing key %q present in zh-Hans.json", k)
		}
	}

	args := map[string]any{
		"count":       2,
		"eta":         "5s",
		"transferred": "1.0 KB",
		"total":       "2.0 KB",
		"rate":        "512 B/s",
		"state":       "Syncing",
		"conflicts":   "2 conflicts",
		"name":        "Work",
		"local":       "/a",
		"remote":      "/b",
		"sec":         30,
		"action":      "Edit",
		"target":      "/a",
		"path":        "Docs",
		"scope":       "global",
		"id":          "map-1",
		"succeeded":   1,
		"failed":      1,
		"errs":        "err",
		"hash":        "abcd",
		"etag":        "efgh",
		"mode":        "SOCKS5",
		"address":     "127.0.0.1:1080",
		"type":        "Shared Drive",
		"label":       "Engineering · SharePoint",
		"size":        "1.0 KB",
	}

	for _, lang := range []string{LocaleEn, LocaleZh} {
		for k := range en {
			formatted := uiCatalog.Format(lang, k, args)
			if formatted == k {
				t.Errorf("locale %s key %q returned raw key", lang, k)
			}
			if strings.Contains(formatted, "{") || strings.Contains(formatted, "}") {
				t.Errorf("locale %s key %q has unreplaced placeholder: %q", lang, k, formatted)
			}
		}
	}
}

func TestLocaleSwitchInDashboardFlyoutAndTray(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)

	clientConn, serverConn := net.Pipe()
	srv := startMockIPCServer(serverConn, func(req ipc.Request) (any, *ipc.RPCError) {
		switch req.Method {
		case ipc.MethodDaemonSubscribe:
			return ipc.SubscribeResult{Subscribed: true}, nil
		case ipc.MethodDaemonStatus:
			return ipc.DaemonStatusResult{
				State:                 "idle",
				Version:               "0.1.0",
				DefaultConflictPolicy: "queue",
				AccountCount:          1,
				MappingCount:          1,
				PendingConflicts:      1,
			}, nil
		case ipc.MethodAccountList:
			return ipc.AccountListResult{Accounts: []ipc.AccountInfo{{
				ID: "acc-1", Provider: "onedrive", DisplayName: "Personal", Status: "active", CreatedAt: now, UpdatedAt: now,
			}}}, nil
		case ipc.MethodMappingList:
			return ipc.MappingListResult{Mappings: []ipc.MappingInfo{{
				ID: "map-1", AccountID: "acc-1", LocalRoot: "/docs", RemoteRoot: "Docs", Mode: "two_way", ConflictPolicy: "inherit", Status: "idle", CreatedAt: now, UpdatedAt: now,
			}}}, nil
		case ipc.MethodConflictList:
			return ipc.ConflictListResult{Conflicts: []ipc.ConflictInfo{{
				ID: "c-1", MappingID: "map-1", RelPath: "a.txt", Kind: "both_modified", Status: "pending", CreatedAt: now,
			}}}, nil
		case ipc.MethodActivityList:
			return ipc.ActivityListResult{}, nil
		case ipc.MethodRemoteListTree:
			return ipc.RemoteListTreeResult{Entries: []ipc.RemoteTreeEntry{{RelPath: "Docs/Sub", IsDir: true}}}, nil
		case ipc.MethodSelectiveSyncGet:
			return ipc.SelectiveSyncGetResult{MappingID: "map-1"}, nil
		case ipc.MethodIgnoreGet:
			return ipc.IgnoreGetResult{
				Scope:             "global",
				Patterns:          []string{"*.tmp"},
				RespectGitignore:  "disabled",
				RespectSyncignore: "disabled",
			}, nil
		default:
			return nil, &ipc.RPCError{Code: ipc.CodeMethodNotFound, Message: req.Method}
		}
	})
	t.Cleanup(srv.close)

	client := ipcclient.New(ipcclient.Options{
		Endpoint:    "pipe://test-i18n",
		NoAutostart: true,
		Dial: func(context.Context, string) (*ipc.Client, error) {
			return ipc.NewClient(clientConn), nil
		},
	})
	if err := client.Start(context.Background()); err != nil {
		t.Fatalf("client.Start: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })

	var tt *ui.Tester
	vs := newViewState(client, Options{
		Version: "0.1.0",
		SetLocale: func(tag string) {
			tt.SetLocale(tag)
		},
	})

	var uiCtx *ui.Context
	root := mainView(vs)
	tt = ui.NewTester(func() {
		uiCtx = ui.Current()
		root()
	}, 1080, 760)
	t.Cleanup(func() {
		tt.SetLocale("")
		tt.Close()
	})
	tt.SetLocale(LocaleEn)

	unsub := client.Subscribe(func(snap ipcclient.Snapshot) {
		uiCtx.Post(func() { vs.applySnapshot(snap) })
	})
	t.Cleanup(unsub)

	waitUntil(t, 2*time.Second, "connected", client.Connected)
	tt.Frame()

	for _, want := range []string{"Overview", "Accounts & Mappings", "Selective Sync & Ignore", "Conflicts", "Up to date", "1 conflict", "System", "中文"} {
		if !tt.HasText(want) {
			t.Fatalf("expected English text %q; texts=%v", want, tt.Texts())
		}
	}

	// Switch to Chinese via the header button.
	if err := tt.Click("中文"); err != nil {
		t.Fatalf("click language switch to Chinese: %v", err)
	}
	tt.Frame()

	for _, want := range []string{"概览", "账号与映射", "选择性同步与忽略", "冲突与日志", "已同步", "1 个冲突", "跟随系统", "EN", "全部暂停", "立即扫描", "正在传输"} {
		if !tt.HasText(want) {
			t.Fatalf("expected Chinese text %q; texts=%v", want, tt.Texts())
		}
	}
	if tt.HasExactText("Overview") || tt.HasExactText("Up to date") {
		t.Fatalf("stale English text remained after switching to Chinese: %v", tt.Texts())
	}

	// Check localized tabs.
	if err := tt.Click("账号与映射"); err != nil {
		t.Fatalf("click Accounts tab in Chinese: %v", err)
	}
	for _, want := range []string{"云盘账号", "添加账号", "目录映射", "新建映射", "双向同步", "继承全局"} {
		if !tt.HasText(want) {
			t.Fatalf("expected Chinese Accounts tab text %q; texts=%v", want, tt.Texts())
		}
	}

	// Open confirm remove dialog in Chinese, then cancel.
	if err := tt.Click("移除"); err != nil {
		t.Fatalf("click Remove in Chinese: %v", err)
	}
	if !tt.HasText("确认移除账号？") || !tt.HasText("取消") {
		t.Fatalf("expected localized confirm dialog; texts=%v", tt.Texts())
	}
	if err := tt.Click("取消"); err != nil {
		t.Fatalf("click Cancel in Chinese confirm dialog: %v", err)
	}

	if err := tt.Click("选择性同步与忽略"); err != nil {
		t.Fatalf("click Rules tab in Chinese: %v", err)
	}
	waitUntil(t, 2*time.Second, "rules tab Chinese loaded", func() bool {
		tt.Frame()
		return tt.HasText("选择性同步") && tt.HasText("忽略规则") && tt.HasText("全局") &&
			tt.HasText("解析 .gitignore 文件") && tt.HasText("存在 .syncignore 时忽略该文件夹")
	})
	for _, want := range []string{
		"读取同步目录及各级子目录中的 .gitignore，按其中的规则忽略匹配的文件和目录（.gitignore 本身仍会同步，不会删除已有文件）。",
		"如果任意文件夹中包含 .syncignore 文件，同步时将跳过整个该文件夹及其所有内容（不会删除已有文件）。",
	} {
		if !tt.HasText(want) {
			t.Fatalf("expected Chinese ignore description %q; texts=%v", want, tt.Texts())
		}
	}

	if err := tt.Click("冲突与日志"); err != nil {
		t.Fatalf("click Conflicts tab in Chinese: %v", err)
	}
	for _, want := range []string{"冲突处理策略", "冲突中心", "保留本地", "保留云端", "保留双方", "活动日志"} {
		if !tt.HasText(want) {
			t.Fatalf("expected Chinese Conflicts tab text %q; texts=%v", want, tt.Texts())
		}
	}

	// Verify Tray Menu and Flyout reflect Chinese when synced under LocaleZh.
	tc := &trayController{vs: vs}
	tc.menu = newTrayMenu(tc, nil, nil, nil)
	snap := client.Snapshot()
	tc.syncMenu(snap)
	if got := tc.menu.ItemByID("panel").Label; got != "显示快捷面板" {
		t.Fatalf("tray panel label in zh-Hans = %q, want 显示快捷面板", got)
	}
	if got := tc.menu.ItemByID("language").Label; got != "Switch to English" {
		t.Fatalf("tray language label in zh-Hans = %q, want Switch to English", got)
	}
	if got := tc.menu.ItemByID("quit_all").Label; got != "完全退出（停止 syncd）" {
		t.Fatalf("tray quit_all label in zh-Hans = %q, want 完全退出（停止 syncd）", got)
	}
	if got := formatTrayToolTip(snap); !strings.Contains(got, "已同步") || !strings.Contains(got, "1 个冲突") {
		t.Fatalf("tray tooltip in zh-Hans = %q", got)
	}

	// Flyout renders in Chinese too.
	flyVS := newViewState(client, Options{Version: "0.1.0"})
	flyVS.applySnapshot(snap)
	flyRoot := flyoutView(flyVS)
	flyTT := ui.NewTester(flyRoot, 360, 420)
	t.Cleanup(flyTT.Close)
	flyTT.SetLocale(LocaleZh)
	for _, want := range []string{"已同步", "正在传输", "打开主面板", "全部暂停"} {
		if !flyTT.HasText(want) {
			t.Fatalf("expected Chinese flyout text %q; texts=%v", want, flyTT.Texts())
		}
	}

	// Switch back to English via the header button.
	tt.SetLocale(LocaleZh)
	if err := tt.Click("EN"); err != nil {
		t.Fatalf("click language switch back to English: %v", err)
	}
	tt.Frame()
	if !tt.HasExactText("Overview") || !tt.HasExactText("Conflict Center") || !tt.HasExactText("System") || !tt.HasExactText("中文") {
		t.Fatalf("expected English restored; texts=%v", tt.Texts())
	}

	tc.syncMenu(snap)
	if got := tc.menu.ItemByID("panel").Label; got != "Show Quick Panel" {
		t.Fatalf("tray panel label restored = %q, want Show Quick Panel", got)
	}
	if got := tc.menu.ItemByID("language").Label; got != "切换到中文" {
		t.Fatalf("tray language label restored = %q, want 切换到中文", got)
	}
	if got := tc.menu.ItemByID("quit_all").Label; got != "Quit Completely (Stop syncd)" {
		t.Fatalf("tray quit_all label restored = %q, want Quit Completely (Stop syncd)", got)
	}

	if u := tt.Untracked(); len(u) > 0 {
		t.Fatalf("untracked signal reads: %v", u)
	}
	if ow := tt.OwnedWrites(); len(ow) > 0 {
		t.Fatalf("owned writes detected: %v", ow)
	}
	if slices.Contains(tt.Texts(), "冲突中心") || slices.Contains(tt.Texts(), "解析 .gitignore 文件") {
		t.Fatalf("Chinese text leaked after switching back to English: %v", tt.Texts())
	}
}
