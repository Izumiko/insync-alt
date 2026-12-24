package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"
)

func main() {
	var (
		cfg         Config
		showVersion bool
	)

	fs := flag.NewFlagSet("syncd", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	fs.StringVar(&cfg.DataDir, "data-dir", "", "override data directory (state.db, credentials.enc, syncd.lock)")
	fs.StringVar(&cfg.ConfigDir, "config-dir", "", "override configuration directory")
	fs.StringVar(&cfg.Endpoint, "endpoint", "", "override local IPC endpoint (named pipe or Unix domain socket)")
	fs.StringVar(&cfg.LogLevel, "log-level", "info", "log level: debug, info, warn, error")
	fs.StringVar(&cfg.LogFile, "log-file", "", "write structured JSON logs to this file instead of stderr")
	fs.DurationVar(&cfg.ReconcileInterval, "reconcile-interval", 0, "override full reconciliation interval (e.g. 15m)")
	fs.DurationVar(&cfg.Debounce, "debounce", 0, "override local filesystem watcher debounce window (e.g. 500ms)")
	fs.BoolVar(&showVersion, "version", false, "print version and exit")

	if err := fs.Parse(os.Args[1:]); err != nil {
		os.Exit(2)
	}
	if showVersion {
		fmt.Println(Version)
		return
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := Run(ctx, cfg); err != nil {
		fmt.Fprintf(os.Stderr, "syncd: %v\n", err)
		os.Exit(1)
	}
}
