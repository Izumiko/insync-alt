package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"strings"
)

// Version is overridden at build time via -ldflags "-X main.Version=...".
var Version = "dev"

// Config holds parsed command-line options for syncui.
type Config struct {
	Endpoint    string
	SyncdBin    string
	NoAutostart bool
	ShowVersion bool
}

// ParseArgs parses syncui CLI flags using a ContinueOnError FlagSet writing usage and errors to stderr.
func ParseArgs(args []string, stderr io.Writer) (Config, error) {
	var cfg Config
	fs := flag.NewFlagSet("syncui", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.StringVar(&cfg.Endpoint, "endpoint", "", "override local IPC endpoint (named pipe or Unix domain socket)")
	fs.StringVar(&cfg.SyncdBin, "syncd-bin", "", "override path to syncd binary for autostart")
	fs.BoolVar(&cfg.NoAutostart, "no-autostart", false, "do not autostart syncd if the IPC endpoint is not listening")
	fs.BoolVar(&cfg.ShowVersion, "version", false, "print version and exit")

	if err := fs.Parse(args); err != nil {
		return Config{}, err
	}
	if fs.NArg() > 0 {
		err := fmt.Errorf("unexpected arguments: %v", fs.Args())
		fmt.Fprintf(fs.Output(), "syncui: %v\n", err)
		return Config{}, err
	}
	cfg.Endpoint = strings.TrimSpace(cfg.Endpoint)
	cfg.SyncdBin = strings.TrimSpace(cfg.SyncdBin)
	return cfg, nil
}

func parseExitCode(err error) int {
	if err == nil || errors.Is(err, flag.ErrHelp) {
		return 0
	}
	return 2
}
