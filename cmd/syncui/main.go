package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"insync-alt/internal/ui/ipcclient"
	"insync-alt/internal/ui/view"
)

func main() {
	cfg, err := ParseArgs(os.Args[1:], os.Stderr)
	if err != nil {
		os.Exit(parseExitCode(err))
	}
	if cfg.ShowVersion {
		fmt.Println(Version)
		return
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := run(ctx, cfg); err != nil {
		fmt.Fprintf(os.Stderr, "syncui: %v\n", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, cfg Config) error {
	client := ipcclient.New(ipcclient.Options{
		Endpoint:    cfg.Endpoint,
		SyncdBin:    cfg.SyncdBin,
		NoAutostart: cfg.NoAutostart,
	})
	if err := client.Start(ctx); err != nil {
		return err
	}
	defer client.Close()

	return view.Run(ctx, view.Options{
		Version: Version,
		Client:  client,
	})
}
