package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"time"

	"insync-alt/internal/backend/credentials"
	"insync-alt/internal/backend/rcloneadapter"
	"insync-alt/internal/engine"
	"insync-alt/internal/rpc"
	"insync-alt/internal/state"
	"insync-alt/pkg/ipc"
)

const (
	shutdownTimeout = 10 * time.Second
	redactedLogVal  = "[REDACTED]"
)

// Version is overridden at build time via -ldflags "-X main.Version=...".
var Version = "dev"

// ErrInstanceLocked is returned when another syncd instance already holds syncd.lock.
var ErrInstanceLocked = errors.New("syncd: instance lock already held")

var (
	logJSONSecretRe  = regexp.MustCompile(`(?i)"(access_token|refresh_token|token_json|client_secret|bearer_token|webdav_pass|webdav_bearer_token|proxy_password|proxy_pass|password|token)"\s*:\s*"(?:[^"\\]|\\.)*"`)
	logQuerySecretRe = regexp.MustCompile(`(?i)\b(access_token|refresh_token|client_secret|bearer_token|webdav_pass|webdav_bearer_token|proxy_password|proxy_pass|password|token|code)=[^&\s"']+`)
	logAuthHeaderRe  = regexp.MustCompile(`(?i)(authorization["']?\s*[:=]\s*["']?(?:bearer|basic)\s+)[^\s"',]+`)
	logAuthSchemeRe  = regexp.MustCompile(`(?i)\b(bearer|basic)\s+[A-Za-z0-9._~+/=-]{8,}`)
	logURLUserinfoRe = regexp.MustCompile(`([a-zA-Z][a-zA-Z0-9+.-]*://)[^/\s@]+@`)
)

var processProxyEnvKeys = []string{
	"HTTP_PROXY",
	"HTTPS_PROXY",
	"ALL_PROXY",
	"NO_PROXY",
	"http_proxy",
	"https_proxy",
	"all_proxy",
	"no_proxy",
}

// clearProcessProxyEnv unsets proxy environment variables so rclone's default
// http.ProxyFromEnvironment fallback performs true direct connections when an account uses direct mode.
func clearProcessProxyEnv() {
	for _, k := range processProxyEnvKeys {
		_ = os.Unsetenv(k)
	}
}

// Config configures a headless syncd daemon instance.
type Config struct {
	DataDir           string
	ConfigDir         string
	Endpoint          string
	LogLevel          string
	LogFile           string
	ReconcileInterval time.Duration
	Debounce          time.Duration
	Version           string
}

// Run starts the headless syncd daemon, serves IPC RPC until ctx is cancelled or daemon.shutdown
// is called, and shuts down all subsystems cleanly.
func Run(ctx context.Context, cfg Config) (retErr error) {
	if ctx == nil {
		ctx = context.Background()
	}
	clearProcessProxyEnv()

	resolved, err := resolveConfig(cfg)
	if err != nil {
		return err
	}

	if err := os.MkdirAll(resolved.DataDir, 0o700); err != nil {
		return fmt.Errorf("syncd: create data dir %q: %w", resolved.DataDir, err)
	}
	if err := os.MkdirAll(resolved.ConfigDir, 0o700); err != nil {
		return fmt.Errorf("syncd: create config dir %q: %w", resolved.ConfigDir, err)
	}

	logger, closeLog, err := newLogger(resolved.LogLevel, resolved.LogFile)
	if err != nil {
		return err
	}
	defer func() {
		if retErr != nil {
			logger.Error("syncd exited with error", "error", retErr.Error())
		} else {
			logger.Info("syncd stopped")
		}
		if closeLog != nil {
			if closeErr := closeLog(); closeErr != nil {
				retErr = errors.Join(retErr, fmt.Errorf("syncd: close log file: %w", closeErr))
			}
		}
	}()

	lockPath := filepath.Join(resolved.DataDir, "syncd.lock")
	lock, err := AcquireInstanceLock(lockPath)
	if err != nil {
		return err
	}
	defer func() {
		if err := lock.Release(); err != nil {
			retErr = errors.Join(retErr, fmt.Errorf("syncd: release lock: %w", err))
		}
	}()

	dbPath := filepath.Join(resolved.DataDir, "state.db")
	openRes, err := state.Open(ctx, dbPath)
	if err != nil {
		return fmt.Errorf("syncd: open state store: %w", err)
	}
	store := openRes.Store
	defer func() {
		if err := store.Close(); err != nil {
			retErr = errors.Join(retErr, fmt.Errorf("syncd: close state store: %w", err))
		}
	}()

	if openRes.RecoveredFromCorruption {
		logger.Warn("recovered from corrupt state database",
			"db_path", dbPath,
			"backup_path", openRes.BackupPath,
		)
		notice := state.ActivityEvent{
			Kind:      "warning",
			Message:   fmt.Sprintf("recovered from corrupt state database; previous database backed up to %s", filepath.Base(openRes.BackupPath)),
			CreatedAt: time.Now().UTC(),
		}
		if _, err := store.AppendActivity(ctx, notice); err != nil {
			return fmt.Errorf("syncd: record corruption recovery activity: %w", err)
		}
	}

	vaultPath := filepath.Join(resolved.DataDir, "credentials.enc")
	vault, err := credentials.OpenVault(vaultPath, credentials.DefaultMasterKeyProvider(resolved.DataDir))
	if err != nil {
		return fmt.Errorf("syncd: open credentials vault: %w", err)
	}

	manager, err := rcloneadapter.NewManager(rcloneadapter.ManagerOptions{
		Credentials: vault,
	})
	if err != nil {
		return fmt.Errorf("syncd: create rclone manager: %w", err)
	}
	oauthSvc := rcloneadapter.NewOAuthService(vault)

	bus := engine.NewProgressBus()
	coord, err := engine.NewCoordinator(engine.Options{
		Store:                 store,
		StoreFactory:          manager.StoreFactory(),
		ProgressBus:           bus,
		DebounceWindow:        resolved.Debounce,
		ReconcileInterval:     resolved.ReconcileInterval,
		TolerateStartupErrors: true,
	})
	if err != nil {
		return fmt.Errorf("syncd: create coordinator: %w", err)
	}

	ln, err := ipc.Listen(resolved.Endpoint)
	if err != nil {
		return fmt.Errorf("syncd: listen on %q: %w", resolved.Endpoint, err)
	}
	closeListener := func() {
		if err := ln.Close(); err != nil && !errors.Is(err, os.ErrClosed) && !errors.Is(err, net.ErrClosed) {
			logger.Debug("ipc listener close error", "error", err.Error())
		}
	}

	runCtx, cancelRun := context.WithCancel(ctx)
	defer cancelRun()

	if err := coord.Start(runCtx); err != nil {
		closeListener()
		return fmt.Errorf("syncd: start coordinator: %w", err)
	}
	defer func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), shutdownTimeout)
		defer stopCancel()
		if err := coord.Stop(stopCtx); err != nil {
			retErr = errors.Join(retErr, fmt.Errorf("syncd: stop coordinator: %w", err))
		}
	}()

	rpcSrv, err := rpc.NewServer(rpc.Options{
		Store:             store,
		Vault:             vault,
		StoreFactory:      manager.StoreFactory(),
		Discoverer:        manager,
		InvalidateAccount: manager.InvalidateAccount,
		OAuth:             oauthSvc,
		Coordinator:       coord,
		ProgressBus:       bus,
		Version:           resolved.Version,
		DataDir:           resolved.DataDir,
		Endpoint:          resolved.Endpoint,
		Logger:            logger,
		OnShutdown:        cancelRun,
	})
	if err != nil {
		closeListener()
		return fmt.Errorf("syncd: create rpc server: %w", err)
	}
	defer func() {
		closeListener()
		if err := rpcSrv.Close(); err != nil {
			retErr = errors.Join(retErr, fmt.Errorf("syncd: close rpc server: %w", err))
		}
	}()

	logger.Info("syncd started",
		"version", resolved.Version,
		"pid", os.Getpid(),
		"data_dir", resolved.DataDir,
		"config_dir", resolved.ConfigDir,
		"endpoint", resolved.Endpoint,
		"key_source", vault.KeySource(),
	)

	if err := rpcSrv.Serve(runCtx, ln); err != nil {
		return fmt.Errorf("syncd: serve ipc: %w", err)
	}
	return nil
}

func resolveConfig(cfg Config) (Config, error) {
	if cfg.ReconcileInterval < 0 {
		return Config{}, fmt.Errorf("syncd: reconcile-interval must be >= 0, got %s", cfg.ReconcileInterval)
	}
	if cfg.Debounce < 0 {
		return Config{}, fmt.Errorf("syncd: debounce must be >= 0, got %s", cfg.Debounce)
	}

	cfg.DataDir = strings.TrimSpace(cfg.DataDir)
	cfg.ConfigDir = strings.TrimSpace(cfg.ConfigDir)
	if cfg.DataDir == "" || cfg.ConfigDir == "" {
		homeDir, err := os.UserHomeDir()
		if err != nil {
			homeDir = ""
		}
		defData, defConfig, err := DefaultDirs(runtime.GOOS, os.LookupEnv, homeDir)
		if err != nil {
			return Config{}, err
		}
		if cfg.DataDir == "" {
			cfg.DataDir = defData
		}
		if cfg.ConfigDir == "" {
			cfg.ConfigDir = defConfig
		}
	}

	cfg.Endpoint = strings.TrimSpace(cfg.Endpoint)
	if cfg.Endpoint == "" {
		ep, err := ipc.DefaultEndpoint()
		if err != nil {
			return Config{}, fmt.Errorf("syncd: resolve default endpoint: %w", err)
		}
		cfg.Endpoint = ep
	}

	if strings.TrimSpace(cfg.Version) == "" {
		cfg.Version = Version
	}
	cfg.LogFile = strings.TrimSpace(cfg.LogFile)
	cfg.LogLevel = strings.TrimSpace(cfg.LogLevel)
	return cfg, nil
}

func newLogger(levelStr, logFile string) (*slog.Logger, func() error, error) {
	level, err := parseLogLevel(levelStr)
	if err != nil {
		return nil, nil, err
	}

	var out io.Writer = os.Stderr
	var closeFn func() error
	if logFile != "" {
		if err := os.MkdirAll(filepath.Dir(logFile), 0o700); err != nil {
			return nil, nil, fmt.Errorf("syncd: create log directory: %w", err)
		}
		f, err := os.OpenFile(logFile, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
		if err != nil {
			return nil, nil, fmt.Errorf("syncd: open log file %q: %w", logFile, err)
		}
		out = f
		closeFn = f.Close
	}

	handler := slog.NewJSONHandler(out, &slog.HandlerOptions{
		Level:       level,
		ReplaceAttr: redactLogAttr,
	})
	return slog.New(handler), closeFn, nil
}

func parseLogLevel(s string) (slog.Level, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "", "info":
		return slog.LevelInfo, nil
	case "debug":
		return slog.LevelDebug, nil
	case "warn", "warning":
		return slog.LevelWarn, nil
	case "error":
		return slog.LevelError, nil
	default:
		return 0, fmt.Errorf("syncd: unsupported log level %q (expected debug, info, warn, or error)", s)
	}
}

func redactLogAttr(_ []string, a slog.Attr) slog.Attr {
	if isSensitiveLogKey(a.Key) {
		a.Value = slog.StringValue(redactedLogVal)
		return a
	}
	switch a.Value.Kind() {
	case slog.KindString:
		a.Value = slog.StringValue(redactLogString(a.Value.String()))
	case slog.KindGroup:
		attrs := a.Value.Group()
		redacted := make([]slog.Attr, len(attrs))
		for i, ga := range attrs {
			redacted[i] = redactLogAttr(nil, ga)
		}
		a.Value = slog.GroupValue(redacted...)
	case slog.KindAny:
		if err, ok := a.Value.Any().(error); ok && err != nil {
			a.Value = slog.StringValue(redactLogString(err.Error()))
		}
	}
	return a
}

func isSensitiveLogKey(key string) bool {
	lower := strings.ToLower(key)
	if lower == "pass" || lower == "pwd" {
		return true
	}
	for _, needle := range []string{
		"password",
		"passwd",
		"passphrase",
		"webdav_pass",
		"proxy_pass",
		"secret",
		"token",
		"authorization",
		"cookie",
		"credential_key",
		"master_key",
	} {
		if strings.Contains(lower, needle) {
			return true
		}
	}
	return false
}

func redactLogString(s string) string {
	out := logJSONSecretRe.ReplaceAllString(s, `"$1":"`+redactedLogVal+`"`)
	out = logQuerySecretRe.ReplaceAllString(out, `$1=`+redactedLogVal)
	out = logAuthHeaderRe.ReplaceAllString(out, `$1`+redactedLogVal)
	out = logAuthSchemeRe.ReplaceAllString(out, `$1 `+redactedLogVal)
	out = logURLUserinfoRe.ReplaceAllString(out, `${1}`+redactedLogVal+`@`)
	return out
}
