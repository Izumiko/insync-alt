package main

import (
	"bytes"
	"errors"
	"flag"
	"strings"
	"testing"
)

func TestParseFlags(t *testing.T) {
	t.Run("defaults", func(t *testing.T) {
		var stderr bytes.Buffer
		cfg, err := ParseArgs(nil, &stderr)
		if err != nil {
			t.Fatalf("ParseArgs(nil) unexpected error: %v (stderr=%q)", err, stderr.String())
		}
		if cfg.Endpoint != "" || cfg.SyncdBin != "" || cfg.NoAutostart || cfg.ShowVersion {
			t.Fatalf("unexpected default config: %+v", cfg)
		}
		if stderr.Len() != 0 {
			t.Fatalf("expected empty stderr, got %q", stderr.String())
		}
	})

	t.Run("explicit flags", func(t *testing.T) {
		var stderr bytes.Buffer
		cfg, err := ParseArgs([]string{
			"--endpoint", `\\.\pipe\insync-test`,
			"--syncd-bin", "/opt/insync/syncd",
			"--no-autostart",
			"--version",
		}, &stderr)
		if err != nil {
			t.Fatalf("ParseArgs unexpected error: %v (stderr=%q)", err, stderr.String())
		}
		if cfg.Endpoint != `\\.\pipe\insync-test` {
			t.Fatalf("Endpoint = %q, want %q", cfg.Endpoint, `\\.\pipe\insync-test`)
		}
		if cfg.SyncdBin != "/opt/insync/syncd" {
			t.Fatalf("SyncdBin = %q, want %q", cfg.SyncdBin, "/opt/insync/syncd")
		}
		if !cfg.NoAutostart {
			t.Fatalf("expected NoAutostart = true")
		}
		if !cfg.ShowVersion {
			t.Fatalf("expected ShowVersion = true")
		}
	})

	t.Run("unknown flag exits 2", func(t *testing.T) {
		var stderr bytes.Buffer
		_, err := ParseArgs([]string{"--definitely-unknown"}, &stderr)
		if err == nil {
			t.Fatalf("expected error for unknown flag")
		}
		if got := parseExitCode(err); got != 2 {
			t.Fatalf("parseExitCode(%v) = %d, want 2", err, got)
		}
		if !strings.Contains(stderr.String(), "definitely-unknown") {
			t.Fatalf("expected stderr to mention unknown flag, got %q", stderr.String())
		}
	})

	t.Run("help exits 0", func(t *testing.T) {
		var stderr bytes.Buffer
		_, err := ParseArgs([]string{"--help"}, &stderr)
		if !errors.Is(err, flag.ErrHelp) {
			t.Fatalf("expected flag.ErrHelp, got %v", err)
		}
		if got := parseExitCode(err); got != 0 {
			t.Fatalf("parseExitCode(flag.ErrHelp) = %d, want 0", got)
		}
	})

	t.Run("unexpected positional argument exits 2", func(t *testing.T) {
		var stderr bytes.Buffer
		_, err := ParseArgs([]string{"extra"}, &stderr)
		if err == nil {
			t.Fatalf("expected error for positional arg")
		}
		if got := parseExitCode(err); got != 2 {
			t.Fatalf("parseExitCode(%v) = %d, want 2", err, got)
		}
	})
}
