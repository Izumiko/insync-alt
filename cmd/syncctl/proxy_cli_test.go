package main

import (
	"encoding/json"
	"strings"
	"testing"

	"insync-alt/pkg/ipc"
)

func TestSyncctl_AccountProxyCLI(t *testing.T) {
	h := newCLIHarness(t)
	dav := newTestDAVServer(t, "alice", "davpass")

	t.Setenv("TEST_SYNCCTL_SOCKS_PASS", "CLI_SOCKS_SECRET")
	t.Setenv("TEST_SYNCCTL_HTTP_PASS", "CLI_HTTP_SECRET")

	stdout, stderr := h.mustRun(
		"--endpoint", h.endpoint,
		"--json",
		"account", "add-webdav",
		"--url", dav.server.URL,
		"--name", "WebDAV CLI Proxy",
		"--user", "alice",
		"--pass", "davpass",
		"--proxy-mode", "socks5",
		"--proxy-address", "127.0.0.1:1080",
		"--proxy-user", "suser",
		"--proxy-pass-env", "TEST_SYNCCTL_SOCKS_PASS",
	)
	if strings.Contains(stdout, "CLI_SOCKS_SECRET") || strings.Contains(stderr, "CLI_SOCKS_SECRET") {
		t.Fatalf("add-webdav output leaked proxy password: stdout=%s stderr=%s", stdout, stderr)
	}

	var addRes ipc.AddWebDAVResult
	if err := json.Unmarshal([]byte(stdout), &addRes); err != nil {
		t.Fatalf("decode add-webdav JSON: %v\nstdout: %s", err, stdout)
	}
	if addRes.Account.Proxy.Mode != "socks5" ||
		addRes.Account.Proxy.Address != "127.0.0.1:1080" ||
		addRes.Account.Proxy.Username != "suser" ||
		!addRes.Account.Proxy.HasPassword {
		t.Fatalf("unexpected Account.Proxy from add-webdav: %+v", addRes.Account.Proxy)
	}
	acctID := addRes.Account.ID

	// account list renders PROXY column without leaking password.
	listOut, listErr := h.mustRun("--endpoint", h.endpoint, "account", "list")
	if !strings.Contains(listOut, "PROXY") || !strings.Contains(listOut, "socks5://suser@127.0.0.1:1080") {
		t.Fatalf("expected PROXY column and formatted proxy in account list output:\n%s", listOut)
	}
	if strings.Contains(listOut, "CLI_SOCKS_SECRET") || strings.Contains(listErr, "CLI_SOCKS_SECRET") {
		t.Fatalf("account list leaked proxy password")
	}

	// set-proxy -> HTTP with password from env.
	httpOut, httpErr := h.mustRun(
		"--endpoint", h.endpoint,
		"--json",
		"account", "set-proxy",
		"--id", acctID,
		"--mode", "http",
		"--address", "127.0.0.1:8080",
		"--user", "huser",
		"--pass-env", "TEST_SYNCCTL_HTTP_PASS",
	)
	if strings.Contains(httpOut, "CLI_HTTP_SECRET") || strings.Contains(httpErr, "CLI_HTTP_SECRET") {
		t.Fatalf("set-proxy leaked HTTP password")
	}
	var setHTTPRes ipc.AccountSetProxyResult
	if err := json.Unmarshal([]byte(httpOut), &setHTTPRes); err != nil {
		t.Fatalf("decode set-proxy JSON: %v\nstdout: %s", err, httpOut)
	}
	if setHTTPRes.Account.Proxy.Mode != "http" ||
		setHTTPRes.Account.Proxy.Address != "127.0.0.1:8080" ||
		setHTTPRes.Account.Proxy.Username != "huser" ||
		!setHTTPRes.Account.Proxy.HasPassword {
		t.Fatalf("unexpected HTTP set-proxy result: %+v", setHTTPRes.Account.Proxy)
	}

	// set-proxy -> --clear-pass clears saved password.
	clearOut, _ := h.mustRun(
		"--endpoint", h.endpoint,
		"--json",
		"account", "set-proxy",
		"--id", acctID,
		"--mode", "http",
		"--address", "127.0.0.1:8080",
		"--user", "huser",
		"--clear-pass",
	)
	var clearRes ipc.AccountSetProxyResult
	if err := json.Unmarshal([]byte(clearOut), &clearRes); err != nil {
		t.Fatalf("decode clear-pass JSON: %v\nstdout: %s", err, clearOut)
	}
	if clearRes.Account.Proxy.HasPassword {
		t.Fatalf("expected HasPassword=false after --clear-pass, got %+v", clearRes.Account.Proxy)
	}

	// set-proxy -> switch back to direct.
	directOut, _ := h.mustRun(
		"--endpoint", h.endpoint,
		"--json",
		"account", "set-proxy",
		"--id", acctID,
		"--mode", "direct",
	)
	var directRes ipc.AccountSetProxyResult
	if err := json.Unmarshal([]byte(directOut), &directRes); err != nil {
		t.Fatalf("decode direct set-proxy JSON: %v\nstdout: %s", err, directOut)
	}
	if directRes.Account.Proxy.Mode != "direct" ||
		directRes.Account.Proxy.Address != "" ||
		directRes.Account.Proxy.Username != "" ||
		directRes.Account.Proxy.HasPassword {
		t.Fatalf("expected direct proxy state, got %+v", directRes.Account.Proxy)
	}

	// Usage validation errors return non-zero exit codes.
	code, _, _ := h.run(
		"--endpoint", h.endpoint,
		"account", "add-webdav",
		"--url", dav.server.URL,
		"--proxy-address", "127.0.0.1:1080",
	)
	if code == exitOK {
		t.Fatalf("expected non-zero exit when --proxy-address given without --proxy-mode")
	}

	code, _, _ = h.run(
		"--endpoint", h.endpoint,
		"account", "set-proxy",
		"--id", acctID,
		"--mode", "http",
		"--address", "127.0.0.1:8080",
		"--pass", "p1",
		"--clear-pass",
	)
	if code == exitOK {
		t.Fatalf("expected non-zero exit when --pass and --clear-pass are combined")
	}

	code, outStr, errStr := h.run(
		"--endpoint", h.endpoint,
		"account", "set-proxy",
		"--id", acctID,
		"--mode", "http",
		"--address", "bad-no-port",
		"--pass", "CLI_ERR_REDACT_SECRET",
	)
	if code == exitOK {
		t.Fatalf("expected non-zero exit for invalid proxy address")
	}
	if strings.Contains(outStr, "CLI_ERR_REDACT_SECRET") || strings.Contains(errStr, "CLI_ERR_REDACT_SECRET") {
		t.Fatalf("error output leaked --pass secret: out=%q err=%q", outStr, errStr)
	}
}
