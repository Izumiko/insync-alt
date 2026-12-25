package rpc

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"insync-alt/internal/backend"
	"insync-alt/internal/backend/credentials"
	"insync-alt/internal/engine"
	"insync-alt/internal/state"
	"insync-alt/pkg/ipc"
)

func TestHandleMappingCreate_CleanupUsesServerCtxOnCanceledCallCtx(t *testing.T) {
	dataDir := t.TempDir()
	openRes, err := state.Open(context.Background(), filepath.Join(dataDir, "state.db"))
	if err != nil {
		t.Fatalf("state.Open: %v", err)
	}
	store := openRes.Store
	t.Cleanup(func() { _ = store.Close() })

	rawKey := bytes.Repeat([]byte{0x51}, 32)
	keyEnv := "INSYNC_ALT_CREATE_CANCEL_KEY_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	t.Setenv(keyEnv, base64.StdEncoding.EncodeToString(rawKey))
	vault, err := credentials.OpenVault(filepath.Join(dataDir, "credentials.enc"), credentials.NewEnvKeyProvider(keyEnv, nil))
	if err != nil {
		t.Fatalf("OpenVault: %v", err)
	}

	acct, err := store.CreateAccount(context.Background(), state.Account{
		ID:            "acc-cancel",
		Provider:      "webdav",
		DisplayName:   "Cancel Test",
		CredentialKey: "cred-cancel",
		Status:        "active",
	})
	if err != nil {
		t.Fatalf("CreateAccount: %v", err)
	}

	var cancelCall context.CancelFunc
	factory := func(ctx context.Context, _ state.Account, _ state.Mapping) (backend.RemoteStore, error) {
		cancelCall()
		return nil, ctx.Err()
	}

	coord, err := engine.NewCoordinator(engine.Options{
		Store:                 store,
		StoreFactory:          factory,
		ProgressBus:           engine.NewProgressBus(),
		WorkerCount:           1,
		DebounceWindow:        100 * time.Millisecond,
		ReconcileInterval:     10 * time.Minute,
		TolerateStartupErrors: false,
	})
	if err != nil {
		t.Fatalf("NewCoordinator: %v", err)
	}
	if err := coord.Start(context.Background()); err != nil {
		t.Fatalf("coord.Start: %v", err)
	}
	t.Cleanup(func() { _ = coord.Stop(context.Background()) })

	srv, err := NewServer(Options{
		Store:        store,
		Vault:        vault,
		StoreFactory: factory,
		Coordinator:  coord,
		Logger:       slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	t.Cleanup(func() { _ = srv.Close() })

	localDir := filepath.Join(t.TempDir(), "cancel-local")
	if err := os.MkdirAll(localDir, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}

	rawParams, err := json.Marshal(ipc.MappingCreateParams{
		ID:               "map-cancel-cleanup",
		AccountID:        acct.ID,
		LocalRoot:        localDir,
		Mode:             state.ModeDownload,
		SelectiveDefault: state.SelectiveDefaultExclude,
		InitialSelectiveRules: []ipc.SelectiveRuleDTO{
			{RelPath: "seed.txt", Rule: state.SelectiveInclude},
		},
	})
	if err != nil {
		t.Fatalf("Marshal params: %v", err)
	}

	callCtx, cancel := context.WithCancel(context.Background())
	cancelCall = cancel
	defer cancel()

	_, _, rpcErr := srv.handleMappingCreate(callCtx, &connState{}, rawParams)
	if rpcErr == nil {
		t.Fatal("expected handleMappingCreate to fail when callCtx is canceled during AddMapping")
	}

	if _, getErr := store.GetMapping(context.Background(), "map-cancel-cleanup"); !errors.Is(getErr, state.ErrNotFound) {
		t.Fatalf("expected mapping row deleted via s.ctx despite canceled callCtx, got err=%v", getErr)
	}
	rules, err := store.ListSelectiveRules(context.Background(), "map-cancel-cleanup")
	if err != nil {
		t.Fatalf("ListSelectiveRules: %v", err)
	}
	if len(rules) != 0 {
		t.Fatalf("expected initial selective rules deleted with mapping, got %+v", rules)
	}
}
