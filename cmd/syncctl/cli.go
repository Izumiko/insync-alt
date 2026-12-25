package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/url"
	"os"
	"sort"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"insync-alt/pkg/ipc"
)

const (
	exitOK    = 0
	exitError = 1
	exitUsage = 2

	defaultTimeout = 30 * time.Second
)

type globalOptions struct {
	endpoint   string
	jsonOutput bool
	timeout    time.Duration
	timeoutSet bool
}

type stringListFlag []string

func (f *stringListFlag) String() string {
	return strings.Join(*f, ",")
}

func (f *stringListFlag) Set(val string) error {
	*f = append(*f, val)
	return nil
}

// Run executes the syncctl CLI command line and returns the process exit code:
// 0 on success, 2 on usage/flag errors, and 1 on IPC/RPC failure.
func Run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	if ctx == nil {
		ctx = context.Background()
	}

	opts, rest, err := parseGlobalFlags(args)
	if err != nil {
		fmt.Fprintf(stderr, "syncctl: %v\n", err)
		return exitUsage
	}

	if len(rest) == 0 {
		printUsage(stderr)
		return exitUsage
	}

	switch rest[0] {
	case "-h", "--help", "help":
		printUsage(stdout)
		return exitOK
	case "ping":
		return runPing(ctx, opts, rest[1:], stdout, stderr)
	case "status":
		return runStatus(ctx, opts, rest[1:], stdout, stderr)
	case "watch":
		return runWatch(ctx, opts, rest[1:], stdout, stderr)
	case "shutdown":
		return runShutdown(ctx, opts, rest[1:], stdout, stderr)
	case "account":
		return runAccount(ctx, opts, rest[1:], stdout, stderr)
	case "mapping":
		return runMapping(ctx, opts, rest[1:], stdout, stderr)
	case "remote":
		return runRemote(ctx, opts, rest[1:], stdout, stderr)
	case "selective":
		return runSelective(ctx, opts, rest[1:], stdout, stderr)
	case "ignore":
		return runIgnore(ctx, opts, rest[1:], stdout, stderr)
	case "conflict":
		return runConflict(ctx, opts, rest[1:], stdout, stderr)
	case "activity":
		return runActivity(ctx, opts, rest[1:], stdout, stderr)
	case "sync":
		return runSync(ctx, opts, rest[1:], stdout, stderr)
	default:
		fmt.Fprintf(stderr, "syncctl: unknown command %q\n", rest[0])
		printUsage(stderr)
		return exitUsage
	}
}

func parseGlobalFlags(args []string) (globalOptions, []string, error) {
	opts := globalOptions{timeout: defaultTimeout}
	rest := make([]string, 0, len(args))

	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			rest = append(rest, args[i:]...)
			break
		}

		switch {
		case arg == "--json" || arg == "-json":
			opts.jsonOutput = true
		case strings.HasPrefix(arg, "--json=") || strings.HasPrefix(arg, "-json="):
			_, rawVal, _ := strings.Cut(arg, "=")
			v, err := strconv.ParseBool(rawVal)
			if err != nil {
				return opts, nil, fmt.Errorf("invalid value for --json: %q", rawVal)
			}
			opts.jsonOutput = v

		case arg == "--endpoint" || arg == "-endpoint":
			if i+1 >= len(args) {
				return opts, nil, errors.New("--endpoint requires a value")
			}
			i++
			if strings.TrimSpace(args[i]) == "" {
				return opts, nil, errors.New("--endpoint cannot be empty")
			}
			opts.endpoint = args[i]
		case strings.HasPrefix(arg, "--endpoint=") || strings.HasPrefix(arg, "-endpoint="):
			_, rawVal, _ := strings.Cut(arg, "=")
			if strings.TrimSpace(rawVal) == "" {
				return opts, nil, errors.New("--endpoint cannot be empty")
			}
			opts.endpoint = rawVal

		case arg == "--timeout" || arg == "-timeout":
			if i+1 >= len(args) {
				return opts, nil, errors.New("--timeout requires a value")
			}
			i++
			d, err := time.ParseDuration(args[i])
			if err != nil || d <= 0 {
				return opts, nil, fmt.Errorf("invalid --timeout duration: %q (must be > 0)", args[i])
			}
			opts.timeout = d
			opts.timeoutSet = true
		case strings.HasPrefix(arg, "--timeout=") || strings.HasPrefix(arg, "-timeout="):
			_, rawVal, _ := strings.Cut(arg, "=")
			d, err := time.ParseDuration(rawVal)
			if err != nil || d <= 0 {
				return opts, nil, fmt.Errorf("invalid --timeout duration: %q (must be > 0)", rawVal)
			}
			opts.timeout = d
			opts.timeoutSet = true

		default:
			rest = append(rest, arg)
		}
	}
	return opts, rest, nil
}

func resolveEndpoint(opts globalOptions) (string, error) {
	if strings.TrimSpace(opts.endpoint) != "" {
		return strings.TrimSpace(opts.endpoint), nil
	}
	return ipc.DefaultEndpoint()
}

func callRPC(ctx context.Context, opts globalOptions, method string, params any, resultOut any, stderr io.Writer, secrets ...string) int {
	endpoint, err := resolveEndpoint(opts)
	if err != nil {
		fmt.Fprintf(stderr, "syncctl: %s\n", scrubSecrets(err.Error(), secrets...))
		return exitError
	}

	callCtx, cancel := context.WithTimeout(ctx, opts.timeout)
	defer cancel()

	client, err := ipc.DialClient(callCtx, endpoint)
	if err != nil {
		fmt.Fprintf(stderr, "syncctl: connect %s: %s\n", endpoint, scrubSecrets(err.Error(), secrets...))
		return exitError
	}
	defer client.Close()

	if err := client.Call(callCtx, method, params, resultOut); err != nil {
		fmt.Fprintf(stderr, "syncctl: %s: %s\n", method, scrubSecrets(err.Error(), secrets...))
		return exitError
	}
	return exitOK
}

func scrubSecrets(msg string, secrets ...string) string {
	seen := make(map[string]struct{}, len(secrets)*3)
	var expanded []string
	add := func(v string) {
		if v == "" {
			return
		}
		if _, ok := seen[v]; ok {
			return
		}
		seen[v] = struct{}{}
		expanded = append(expanded, v)
	}
	for _, s := range secrets {
		if s == "" {
			continue
		}
		add(s)
		add(url.QueryEscape(s))
		add(url.PathEscape(s))
	}
	sort.Slice(expanded, func(i, j int) bool {
		return len(expanded[i]) > len(expanded[j])
	})
	for _, s := range expanded {
		msg = strings.ReplaceAll(msg, s, "[REDACTED]")
	}
	return msg
}

func extractOAuthSecrets(codeOrCallbackURL string) []string {
	raw := strings.TrimSpace(codeOrCallbackURL)
	if raw == "" {
		return nil
	}
	out := []string{codeOrCallbackURL}
	addQuery := func(q url.Values) {
		if code := q.Get("code"); code != "" {
			out = append(out, code)
		}
		if st := q.Get("state"); st != "" {
			out = append(out, st)
		}
	}
	if parsed, err := url.Parse(raw); err == nil && parsed.RawQuery != "" {
		addQuery(parsed.Query())
	} else if !strings.Contains(raw, "://") && (strings.Contains(raw, "code=") || strings.Contains(raw, "state=")) {
		if q, err := url.ParseQuery(strings.TrimPrefix(raw, "?")); err == nil {
			addQuery(q)
		}
	}
	return out
}

func newFlagSet(name string, stderr io.Writer) *flag.FlagSet {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(stderr)
	return fs
}

func parseFlags(fs *flag.FlagSet, args []string) (int, bool) {
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return exitOK, false
		}
		return exitUsage, false
	}
	return exitOK, true
}

func rejectExtraArgs(fs *flag.FlagSet, stderr io.Writer) bool {
	if fs.NArg() > 0 {
		fmt.Fprintf(stderr, "syncctl %s: unexpected arguments: %s\n", fs.Name(), strings.Join(fs.Args(), " "))
		return false
	}
	return true
}

func resolveSingleID(args []string, flagVal, flagName, label string) (string, error) {
	val := strings.TrimSpace(flagVal)
	if val != "" && len(args) > 0 {
		return "", fmt.Errorf("cannot specify both %s and positional %s", flagName, label)
	}
	if val != "" {
		return val, nil
	}
	if len(args) == 1 {
		id := strings.TrimSpace(args[0])
		if id == "" {
			return "", fmt.Errorf("%s cannot be empty", flagName)
		}
		return id, nil
	}
	if len(args) > 1 {
		return "", fmt.Errorf("unexpected extra arguments: %s", strings.Join(args[1:], " "))
	}
	return "", fmt.Errorf("%s is required", flagName)
}

func resolveSecret(directVal string, directSet bool, envName string, envSet bool, directFlag, envFlag string) (string, error) {
	if directSet && envSet {
		return "", fmt.Errorf("cannot specify both %s and %s", directFlag, envFlag)
	}
	if envSet {
		envName = strings.TrimSpace(envName)
		if envName == "" {
			return "", fmt.Errorf("%s cannot be empty", envFlag)
		}
		v, ok := os.LookupEnv(envName)
		if !ok {
			return "", fmt.Errorf("environment variable %s is not set", envName)
		}
		if v == "" {
			return "", fmt.Errorf("environment variable %s is empty", envName)
		}
		return v, nil
	}
	return directVal, nil
}

func visitedFlags(fs *flag.FlagSet) map[string]bool {
	visited := make(map[string]bool)
	fs.Visit(func(f *flag.Flag) {
		visited[f.Name] = true
	})
	return visited
}

func printJSON(w io.Writer, v any) int {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	if err := enc.Encode(v); err != nil {
		return exitError
	}
	return exitOK
}

// --- Daemon commands ---

func runPing(ctx context.Context, opts globalOptions, args []string, stdout, stderr io.Writer) int {
	fs := newFlagSet("ping", stderr)
	if code, ok := parseFlags(fs, args); !ok {
		return code
	}
	if !rejectExtraArgs(fs, stderr) {
		return exitUsage
	}
	var res ipc.PingResult
	if code := callRPC(ctx, opts, ipc.MethodDaemonPing, nil, &res, stderr); code != exitOK {
		return code
	}
	if opts.jsonOutput {
		return printJSON(stdout, res)
	}
	fmt.Fprintf(stdout, "OK: %v  Version: %s  PID: %d  Time: %s\n",
		res.OK, res.Version, res.PID, res.ServerTime.Format(time.RFC3339))
	return exitOK
}

func runStatus(ctx context.Context, opts globalOptions, args []string, stdout, stderr io.Writer) int {
	fs := newFlagSet("status", stderr)
	if code, ok := parseFlags(fs, args); !ok {
		return code
	}
	if !rejectExtraArgs(fs, stderr) {
		return exitUsage
	}
	var res ipc.DaemonStatusResult
	if code := callRPC(ctx, opts, ipc.MethodDaemonStatus, nil, &res, stderr); code != exitOK {
		return code
	}
	if opts.jsonOutput {
		return printJSON(stdout, res)
	}
	fmt.Fprintf(stdout, "State: %s\n", res.State)
	fmt.Fprintf(stdout, "Version: %s\n", res.Version)
	fmt.Fprintf(stdout, "PID: %d\n", res.PID)
	fmt.Fprintf(stdout, "Uptime: %ds\n", res.UptimeSeconds)
	if res.Endpoint != "" {
		fmt.Fprintf(stdout, "Endpoint: %s\n", res.Endpoint)
	}
	fmt.Fprintf(stdout, "Global Paused: %v\n", res.GlobalPaused)
	fmt.Fprintf(stdout, "Default Conflict Policy: %s\n", res.DefaultConflictPolicy)
	fmt.Fprintf(stdout, "Accounts: %d  Mappings: %d  Pending Conflicts: %d  Active Transfers: %d\n",
		res.AccountCount, res.MappingCount, res.PendingConflicts, len(res.ActiveTransfers))
	if len(res.Mappings) > 0 {
		fmt.Fprintln(stdout)
		printMappingsTable(stdout, res.Mappings)
	}
	return exitOK
}

func runShutdown(ctx context.Context, opts globalOptions, args []string, stdout, stderr io.Writer) int {
	fs := newFlagSet("shutdown", stderr)
	if code, ok := parseFlags(fs, args); !ok {
		return code
	}
	if !rejectExtraArgs(fs, stderr) {
		return exitUsage
	}
	var res ipc.ShutdownResult
	if code := callRPC(ctx, opts, ipc.MethodDaemonShutdown, nil, &res, stderr); code != exitOK {
		return code
	}
	if opts.jsonOutput {
		return printJSON(stdout, res)
	}
	fmt.Fprintf(stdout, "Stopping: %v\n", res.Stopping)
	return exitOK
}

func runWatch(ctx context.Context, opts globalOptions, args []string, stdout, stderr io.Writer) int {
	fs := newFlagSet("watch", stderr)
	var rawEvents stringListFlag
	var count int
	fs.Var(&rawEvents, "events", "event types to subscribe to (comma-separated or repeatable)")
	fs.IntVar(&count, "count", 0, "stop after receiving N events (0 = stream until interrupted)")
	if code, ok := parseFlags(fs, args); !ok {
		return code
	}
	if !rejectExtraArgs(fs, stderr) {
		return exitUsage
	}
	if count < 0 {
		fmt.Fprintln(stderr, "syncctl watch: --count must be >= 0")
		return exitUsage
	}

	var events []string
	for _, group := range rawEvents {
		for _, part := range strings.Split(group, ",") {
			if norm := normalizeEventName(part); norm != "" {
				events = append(events, norm)
			}
		}
	}

	endpoint, err := resolveEndpoint(opts)
	if err != nil {
		fmt.Fprintf(stderr, "syncctl: %v\n", err)
		return exitError
	}

	streamCtx := ctx
	var cancelStream context.CancelFunc
	if opts.timeoutSet {
		streamCtx, cancelStream = context.WithTimeout(ctx, opts.timeout)
		defer cancelStream()
	}

	setupCtx, cancelSetup := context.WithTimeout(streamCtx, opts.timeout)
	defer cancelSetup()

	client, err := ipc.DialClient(setupCtx, endpoint)
	if err != nil {
		fmt.Fprintf(stderr, "syncctl: connect %s: %v\n", endpoint, err)
		return exitError
	}
	defer client.Close()

	var subRes ipc.SubscribeResult
	if err := client.Call(setupCtx, ipc.MethodDaemonSubscribe, ipc.SubscribeParams{Events: events}, &subRes); err != nil {
		fmt.Fprintf(stderr, "syncctl: %s: %v\n", ipc.MethodDaemonSubscribe, err)
		return exitError
	}

	seen := 0
	for {
		select {
		case <-streamCtx.Done():
			if count > 0 && seen < count {
				fmt.Fprintf(stderr, "syncctl watch: %v\n", streamCtx.Err())
				return exitError
			}
			return exitOK
		case notif, ok := <-client.Events():
			if !ok {
				if count > 0 && seen < count {
					fmt.Fprintln(stderr, "syncctl watch: event stream closed before receiving requested count")
					return exitError
				}
				if streamCtx.Err() == nil {
					fmt.Fprintln(stderr, "syncctl watch: event stream closed unexpectedly")
					return exitError
				}
				return exitOK
			}
			if opts.jsonOutput {
				line, err := json.Marshal(notif)
				if err != nil {
					fmt.Fprintf(stderr, "syncctl watch: encode event: %v\n", err)
					return exitError
				}
				fmt.Fprintf(stdout, "%s\n", line)
			} else {
				fmt.Fprintln(stdout, formatEventText(notif))
			}
			seen++
			if count > 0 && seen >= count {
				return exitOK
			}
		}
	}
}

func normalizeEventName(raw string) string {
	name := strings.TrimSpace(raw)
	switch name {
	case "state_changed", "transfer_progress", "conflict_detected", "conflict_resolved", "activity_added":
		return "event." + name
	default:
		return name
	}
}

func formatEventText(notif ipc.Notification) string {
	switch notif.Method {
	case ipc.EventStateChanged:
		var ev ipc.StateChangedEvent
		if json.Unmarshal(notif.Params, &ev) == nil {
			msg := fmt.Sprintf("%s  %s  mapping=%s  state=%s",
				ev.OccurredAt.Format(time.RFC3339), notif.Method, ev.MappingID, ev.State)
			if ev.Error != "" {
				msg += "  error=" + ev.Error
			}
			return msg
		}
	case ipc.EventTransferProgress:
		var ev ipc.TransferProgressEvent
		if json.Unmarshal(notif.Params, &ev) == nil {
			return fmt.Sprintf("%s  %s  mapping=%s  active=%d",
				ev.OccurredAt.Format(time.RFC3339), notif.Method, ev.MappingID, len(ev.Transfers))
		}
	case ipc.EventConflictDetected, ipc.EventConflictResolved:
		var ev ipc.ConflictEvent
		if json.Unmarshal(notif.Params, &ev) == nil {
			return fmt.Sprintf("%s  %s  mapping=%s  conflict=%s  path=%s  status=%s",
				ev.OccurredAt.Format(time.RFC3339), notif.Method, ev.MappingID, ev.Conflict.ID, ev.Conflict.RelPath, ev.Conflict.Status)
		}
	case ipc.EventActivityAdded:
		var ev ipc.ActivityAddedEvent
		if json.Unmarshal(notif.Params, &ev) == nil {
			return fmt.Sprintf("%s  %s  mapping=%s  kind=%s  %s",
				ev.OccurredAt.Format(time.RFC3339), notif.Method, ev.MappingID, ev.Activity.Kind, ev.Activity.Message)
		}
	}
	return fmt.Sprintf("%s  %s", notif.Method, string(notif.Params))
}

// --- Account commands ---

func runAccount(ctx context.Context, opts globalOptions, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprintln(stderr, "syncctl account: action required (list, start-oauth, complete-oauth, add-webdav, reauth, set-proxy, remove)")
		return exitUsage
	}
	switch args[0] {
	case "list":
		fs := newFlagSet("account list", stderr)
		if code, ok := parseFlags(fs, args[1:]); !ok {
			return code
		}
		if !rejectExtraArgs(fs, stderr) {
			return exitUsage
		}
		var res ipc.AccountListResult
		if code := callRPC(ctx, opts, ipc.MethodAccountList, nil, &res, stderr); code != exitOK {
			return code
		}
		if opts.jsonOutput {
			return printJSON(stdout, res)
		}
		printAccountsTable(stdout, res.Accounts)
		return exitOK

	case "start-oauth":
		fs := newFlagSet("account start-oauth", stderr)
		var params ipc.StartOAuthParams
		var secretEnv, proxyMode, proxyAddr, proxyUser, proxyPass, proxyPassEnv string
		fs.StringVar(&params.AccountID, "id", "", "optional account ID")
		fs.StringVar(&params.Provider, "provider", "", "OAuth provider (required)")
		fs.StringVar(&params.DisplayName, "name", "", "display name")
		fs.StringVar(&params.ClientID, "client-id", "", "OAuth client ID")
		fs.StringVar(&params.ClientSecret, "client-secret", "", "OAuth client secret")
		fs.StringVar(&secretEnv, "client-secret-env", "", "read OAuth client secret from environment variable")
		fs.StringVar(&params.AuthURL, "auth-url", "", "override OAuth auth URL")
		fs.StringVar(&params.TokenURL, "token-url", "", "override OAuth token URL")
		fs.StringVar(&params.Region, "region", "", "provider region")
		fs.StringVar(&params.Tenant, "tenant", "", "provider tenant")
		fs.StringVar(&params.ListenAddr, "listen-addr", "", "loopback listener address")
		fs.BoolVar(&params.Headless, "headless", false, "force headless manual code flow")
		fs.StringVar(&proxyMode, "proxy-mode", "", "proxy mode: direct, http, or socks5")
		fs.StringVar(&proxyAddr, "proxy-address", "", "proxy host:port")
		fs.StringVar(&proxyUser, "proxy-user", "", "proxy username")
		fs.StringVar(&proxyPass, "proxy-pass", "", "proxy password")
		fs.StringVar(&proxyPassEnv, "proxy-pass-env", "", "read proxy password from environment variable")
		if code, ok := parseFlags(fs, args[1:]); !ok {
			return code
		}
		if !rejectExtraArgs(fs, stderr) {
			return exitUsage
		}
		if strings.TrimSpace(params.Provider) == "" {
			fmt.Fprintln(stderr, "syncctl account start-oauth: --provider is required")
			return exitUsage
		}
		visited := visitedFlags(fs)
		secret, err := resolveSecret(params.ClientSecret, visited["client-secret"], secretEnv, visited["client-secret-env"], "--client-secret", "--client-secret-env")
		if err != nil {
			fmt.Fprintf(stderr, "syncctl account start-oauth: %v\n", err)
			return exitUsage
		}
		proxyInput, proxySecret, err := parseOptionalProxyFlags(visited, proxyMode, proxyAddr, proxyUser, proxyPass, proxyPassEnv, false)
		if err != nil {
			fmt.Fprintf(stderr, "syncctl account start-oauth: %v\n", err)
			return exitUsage
		}
		params.ClientSecret = secret
		params.Proxy = proxyInput
		var res ipc.StartOAuthResult
		if code := callRPC(ctx, opts, ipc.MethodAccountStartOAuth, params, &res, stderr, secret, proxySecret); code != exitOK {
			return code
		}
		if opts.jsonOutput {
			return printJSON(stdout, res)
		}
		printStartOAuth(stdout, res)
		return exitOK

	case "complete-oauth":
		fs := newFlagSet("account complete-oauth", stderr)
		var params ipc.CompleteOAuthParams
		fs.StringVar(&params.SessionID, "session", "", "OAuth session ID (required)")
		fs.StringVar(&params.CodeOrCallbackURL, "code", "", "authorization code or full callback URL (required)")
		if code, ok := parseFlags(fs, args[1:]); !ok {
			return code
		}
		if !rejectExtraArgs(fs, stderr) {
			return exitUsage
		}
		if strings.TrimSpace(params.SessionID) == "" || strings.TrimSpace(params.CodeOrCallbackURL) == "" {
			fmt.Fprintln(stderr, "syncctl account complete-oauth: --session and --code are required")
			return exitUsage
		}
		var res ipc.CompleteOAuthResult
		if code := callRPC(ctx, opts, ipc.MethodAccountCompleteOAuth, params, &res, stderr, extractOAuthSecrets(params.CodeOrCallbackURL)...); code != exitOK {
			return code
		}
		if opts.jsonOutput {
			return printJSON(stdout, res)
		}
		printAccountsTable(stdout, []ipc.AccountInfo{res.Account})
		return exitOK

	case "add-webdav":
		fs := newFlagSet("account add-webdav", stderr)
		var params ipc.AddWebDAVParams
		var passEnv, bearerEnv, proxyMode, proxyAddr, proxyUser, proxyPass, proxyPassEnv string
		fs.StringVar(&params.AccountID, "id", "", "optional account ID")
		fs.StringVar(&params.DisplayName, "name", "", "display name")
		fs.StringVar(&params.URL, "url", "", "WebDAV server URL (required)")
		fs.StringVar(&params.Vendor, "vendor", "", "WebDAV vendor")
		fs.StringVar(&params.User, "user", "", "WebDAV username")
		fs.StringVar(&params.Password, "pass", "", "WebDAV password")
		fs.StringVar(&passEnv, "pass-env", "", "read WebDAV password from environment variable")
		fs.StringVar(&params.BearerToken, "bearer", "", "WebDAV bearer token")
		fs.StringVar(&bearerEnv, "bearer-env", "", "read WebDAV bearer token from environment variable")
		fs.StringVar(&proxyMode, "proxy-mode", "", "proxy mode: direct, http, or socks5")
		fs.StringVar(&proxyAddr, "proxy-address", "", "proxy host:port")
		fs.StringVar(&proxyUser, "proxy-user", "", "proxy username")
		fs.StringVar(&proxyPass, "proxy-pass", "", "proxy password")
		fs.StringVar(&proxyPassEnv, "proxy-pass-env", "", "read proxy password from environment variable")
		if code, ok := parseFlags(fs, args[1:]); !ok {
			return code
		}
		if !rejectExtraArgs(fs, stderr) {
			return exitUsage
		}
		if strings.TrimSpace(params.URL) == "" {
			fmt.Fprintln(stderr, "syncctl account add-webdav: --url is required")
			return exitUsage
		}
		visited := visitedFlags(fs)
		pass, err := resolveSecret(params.Password, visited["pass"], passEnv, visited["pass-env"], "--pass", "--pass-env")
		if err != nil {
			fmt.Fprintf(stderr, "syncctl account add-webdav: %v\n", err)
			return exitUsage
		}
		bearer, err := resolveSecret(params.BearerToken, visited["bearer"], bearerEnv, visited["bearer-env"], "--bearer", "--bearer-env")
		if err != nil {
			fmt.Fprintf(stderr, "syncctl account add-webdav: %v\n", err)
			return exitUsage
		}
		proxyInput, proxySecret, err := parseOptionalProxyFlags(visited, proxyMode, proxyAddr, proxyUser, proxyPass, proxyPassEnv, false)
		if err != nil {
			fmt.Fprintf(stderr, "syncctl account add-webdav: %v\n", err)
			return exitUsage
		}
		params.Password = pass
		params.BearerToken = bearer
		params.Proxy = proxyInput
		var res ipc.AddWebDAVResult
		if code := callRPC(ctx, opts, ipc.MethodAccountAddWebDAV, params, &res, stderr, pass, bearer, proxySecret); code != exitOK {
			return code
		}
		if opts.jsonOutput {
			return printJSON(stdout, res)
		}
		printAccountsTable(stdout, []ipc.AccountInfo{res.Account})
		return exitOK

	case "reauth":
		fs := newFlagSet("account reauth", stderr)
		var params ipc.AccountReauthParams
		var secretEnv, passEnv, bearerEnv, proxyMode, proxyAddr, proxyUser, proxyPass, proxyPassEnv string
		var proxyClearPass bool
		fs.StringVar(&params.AccountID, "id", "", "account ID (required)")
		fs.StringVar(&params.DisplayName, "name", "", "updated display name")
		fs.StringVar(&params.ClientID, "client-id", "", "OAuth client ID")
		fs.StringVar(&params.ClientSecret, "client-secret", "", "OAuth client secret")
		fs.StringVar(&secretEnv, "client-secret-env", "", "read OAuth client secret from environment variable")
		fs.StringVar(&params.AuthURL, "auth-url", "", "override OAuth auth URL")
		fs.StringVar(&params.TokenURL, "token-url", "", "override OAuth token URL")
		fs.StringVar(&params.Region, "region", "", "provider region")
		fs.StringVar(&params.Tenant, "tenant", "", "provider tenant")
		fs.StringVar(&params.ListenAddr, "listen-addr", "", "loopback listener address")
		fs.BoolVar(&params.Headless, "headless", false, "force headless manual code flow")
		fs.StringVar(&params.URL, "url", "", "updated WebDAV URL")
		fs.StringVar(&params.Vendor, "vendor", "", "updated WebDAV vendor")
		fs.StringVar(&params.User, "user", "", "updated WebDAV username")
		fs.StringVar(&params.Password, "pass", "", "updated WebDAV password")
		fs.StringVar(&passEnv, "pass-env", "", "read updated WebDAV password from environment variable")
		fs.StringVar(&params.BearerToken, "bearer", "", "updated WebDAV bearer token")
		fs.StringVar(&bearerEnv, "bearer-env", "", "read updated WebDAV bearer token from environment variable")
		fs.StringVar(&proxyMode, "proxy-mode", "", "updated proxy mode: direct, http, or socks5")
		fs.StringVar(&proxyAddr, "proxy-address", "", "updated proxy host:port")
		fs.StringVar(&proxyUser, "proxy-user", "", "updated proxy username")
		fs.StringVar(&proxyPass, "proxy-pass", "", "updated proxy password")
		fs.StringVar(&proxyPassEnv, "proxy-pass-env", "", "read updated proxy password from environment variable")
		fs.BoolVar(&proxyClearPass, "proxy-clear-pass", false, "clear saved proxy password")
		if code, ok := parseFlags(fs, args[1:]); !ok {
			return code
		}
		id, err := resolveSingleID(fs.Args(), params.AccountID, "--id", "account ID")
		if err != nil {
			fmt.Fprintf(stderr, "syncctl account reauth: %v\n", err)
			return exitUsage
		}
		params.AccountID = id
		visited := visitedFlags(fs)
		secret, err := resolveSecret(params.ClientSecret, visited["client-secret"], secretEnv, visited["client-secret-env"], "--client-secret", "--client-secret-env")
		if err != nil {
			fmt.Fprintf(stderr, "syncctl account reauth: %v\n", err)
			return exitUsage
		}
		pass, err := resolveSecret(params.Password, visited["pass"], passEnv, visited["pass-env"], "--pass", "--pass-env")
		if err != nil {
			fmt.Fprintf(stderr, "syncctl account reauth: %v\n", err)
			return exitUsage
		}
		bearer, err := resolveSecret(params.BearerToken, visited["bearer"], bearerEnv, visited["bearer-env"], "--bearer", "--bearer-env")
		if err != nil {
			fmt.Fprintf(stderr, "syncctl account reauth: %v\n", err)
			return exitUsage
		}
		proxyInput, proxySecret, err := parseOptionalProxyFlags(visited, proxyMode, proxyAddr, proxyUser, proxyPass, proxyPassEnv, proxyClearPass)
		if err != nil {
			fmt.Fprintf(stderr, "syncctl account reauth: %v\n", err)
			return exitUsage
		}
		params.ClientSecret = secret
		params.Password = pass
		params.BearerToken = bearer
		params.Proxy = proxyInput
		var res ipc.AccountReauthResult
		if code := callRPC(ctx, opts, ipc.MethodAccountReauth, params, &res, stderr, secret, pass, bearer, proxySecret); code != exitOK {
			return code
		}
		if opts.jsonOutput {
			return printJSON(stdout, res)
		}
		printAccountsTable(stdout, []ipc.AccountInfo{res.Account})
		if res.OAuth != nil {
			fmt.Fprintln(stdout)
			printStartOAuth(stdout, *res.OAuth)
		}
		return exitOK

	case "set-proxy":
		fs := newFlagSet("account set-proxy", stderr)
		var idFlag, mode, addr, user, pass, passEnv string
		var clearPass bool
		fs.StringVar(&idFlag, "id", "", "account ID (required)")
		fs.StringVar(&mode, "mode", "", "proxy mode: direct, http, or socks5 (required)")
		fs.StringVar(&addr, "address", "", "proxy host:port (required for http/socks5)")
		fs.StringVar(&user, "user", "", "proxy username")
		fs.StringVar(&pass, "pass", "", "proxy password")
		fs.StringVar(&passEnv, "pass-env", "", "read proxy password from environment variable")
		fs.BoolVar(&clearPass, "clear-pass", false, "clear saved proxy password")
		if code, ok := parseFlags(fs, args[1:]); !ok {
			return code
		}
		id, err := resolveSingleID(fs.Args(), idFlag, "--id", "account ID")
		if err != nil {
			fmt.Fprintf(stderr, "syncctl account set-proxy: %v\n", err)
			return exitUsage
		}
		if strings.TrimSpace(mode) == "" {
			fmt.Fprintln(stderr, "syncctl account set-proxy: --mode is required")
			return exitUsage
		}
		visited := visitedFlags(fs)
		if (visited["pass"] || visited["pass-env"]) && clearPass {
			fmt.Fprintln(stderr, "syncctl account set-proxy: cannot specify both password and --clear-pass")
			return exitUsage
		}
		resolvedPass, err := resolveSecret(pass, visited["pass"], passEnv, visited["pass-env"], "--pass", "--pass-env")
		if err != nil {
			fmt.Fprintf(stderr, "syncctl account set-proxy: %v\n", err)
			return exitUsage
		}
		params := ipc.AccountSetProxyParams{
			AccountID: id,
			Proxy: &ipc.ProxyInput{
				Mode:          strings.TrimSpace(mode),
				Address:       strings.TrimSpace(addr),
				Username:      strings.TrimSpace(user),
				Password:      resolvedPass,
				ClearPassword: clearPass,
			},
		}
		var res ipc.AccountSetProxyResult
		if code := callRPC(ctx, opts, ipc.MethodAccountSetProxy, params, &res, stderr, resolvedPass); code != exitOK {
			return code
		}
		if opts.jsonOutput {
			return printJSON(stdout, res)
		}
		printAccountsTable(stdout, []ipc.AccountInfo{res.Account})
		return exitOK

	case "remove":
		fs := newFlagSet("account remove", stderr)
		var idFlag string
		fs.StringVar(&idFlag, "id", "", "account ID (required)")
		if code, ok := parseFlags(fs, args[1:]); !ok {
			return code
		}
		id, err := resolveSingleID(fs.Args(), idFlag, "--id", "account ID")
		if err != nil {
			fmt.Fprintf(stderr, "syncctl account remove: %v\n", err)
			return exitUsage
		}
		if code := callRPC(ctx, opts, ipc.MethodAccountRemove, ipc.AccountRemoveParams{AccountID: id}, nil, stderr); code != exitOK {
			return code
		}
		if opts.jsonOutput {
			return printJSON(stdout, map[string]any{"removed": true, "account_id": id})
		}
		fmt.Fprintf(stdout, "Removed account %s\n", id)
		return exitOK

	default:
		fmt.Fprintf(stderr, "syncctl account: unknown action %q\n", args[0])
		return exitUsage
	}
}

// --- Mapping commands ---

func runMapping(ctx context.Context, opts globalOptions, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprintln(stderr, "syncctl mapping: action required (list, create, update, delete, pause, resume)")
		return exitUsage
	}
	switch args[0] {
	case "list":
		fs := newFlagSet("mapping list", stderr)
		var accountID string
		fs.StringVar(&accountID, "account", "", "filter by account ID")
		if code, ok := parseFlags(fs, args[1:]); !ok {
			return code
		}
		if !rejectExtraArgs(fs, stderr) {
			return exitUsage
		}
		var params any
		if strings.TrimSpace(accountID) != "" {
			params = struct {
				AccountID string `json:"account_id"`
			}{AccountID: strings.TrimSpace(accountID)}
		}
		var res ipc.MappingListResult
		if code := callRPC(ctx, opts, ipc.MethodMappingList, params, &res, stderr); code != exitOK {
			return code
		}
		if opts.jsonOutput {
			return printJSON(stdout, res)
		}
		printMappingsTable(stdout, res.Mappings)
		return exitOK

	case "create":
		fs := newFlagSet("mapping create", stderr)
		var params ipc.MappingCreateParams
		var includes, includesAuto, excludes stringListFlag
		fs.StringVar(&params.ID, "id", "", "optional mapping ID")
		fs.StringVar(&params.AccountID, "account", "", "account ID (required)")
		fs.StringVar(&params.RemoteDriveID, "remote-drive-id", "", "optional remote drive ID")
		fs.StringVar(&params.RemoteDriveType, "remote-drive-type", "", "optional remote drive type")
		fs.StringVar(&params.RemoteRootID, "remote-root-id", "", "optional remote root object ID")
		fs.StringVar(&params.LocalRoot, "local", "", "local directory path (required)")
		fs.StringVar(&params.RemoteRoot, "remote", "", "remote directory path")
		fs.StringVar(&params.Mode, "mode", "", "sync mode: two_way, backup, or download (required)")
		fs.BoolVar(&params.BackupDeleteRemote, "backup-delete-remote", false, "mirror local deletes in backup mode")
		fs.BoolVar(&params.DownloadDeleteLocal, "download-delete-local", false, "mirror remote deletes in download mode")
		fs.StringVar(&params.SelectiveDefault, "selective-default", "", "selective sync default: include or exclude")
		registerSelectiveRuleFlags(fs, &includes, &includesAuto, &excludes)
		fs.StringVar(&params.ConflictPolicy, "conflict-policy", "", "conflict policy: inherit, queue, or auto_rename")
		fs.IntVar(&params.PollIntervalSec, "poll-interval", 0, "poll interval in seconds")
		fs.BoolVar(&params.Paused, "paused", false, "create mapping in paused state")
		if code, ok := parseFlags(fs, args[1:]); !ok {
			return code
		}
		if !rejectExtraArgs(fs, stderr) {
			return exitUsage
		}
		if strings.TrimSpace(params.AccountID) == "" || strings.TrimSpace(params.LocalRoot) == "" || strings.TrimSpace(params.Mode) == "" {
			fmt.Fprintln(stderr, "syncctl mapping create: --account, --local, and --mode are required")
			return exitUsage
		}
		if params.PollIntervalSec < 0 {
			fmt.Fprintln(stderr, "syncctl mapping create: --poll-interval must be >= 0")
			return exitUsage
		}
		visited := visitedFlags(fs)
		if visited["selective-default"] {
			val := strings.TrimSpace(params.SelectiveDefault)
			if val == "" {
				fmt.Fprintln(stderr, "syncctl mapping create: --selective-default cannot be empty")
				return exitUsage
			}
			params.SelectiveDefault = val
		}
		if rules := parseSelectiveRuleFlags(includes, includesAuto, excludes); len(rules) > 0 {
			params.InitialSelectiveRules = rules
		}
		var res ipc.MappingInfo
		if code := callRPC(ctx, opts, ipc.MethodMappingCreate, params, &res, stderr); code != exitOK {
			return code
		}
		if opts.jsonOutput {
			return printJSON(stdout, res)
		}
		printMappingsTable(stdout, []ipc.MappingInfo{res})
		return exitOK

	case "update":
		fs := newFlagSet("mapping update", stderr)
		var (
			idFlag, localRoot, remoteRoot, driveID, driveType, remoteRootID, mode, selectiveDefault, policy string
			backupDelete, downloadDelete, clearRules, paused                                                bool
			pollInterval                                                                                    int
			includes, includesAuto, excludes                                                                stringListFlag
		)
		fs.StringVar(&idFlag, "id", "", "mapping ID (required)")
		fs.StringVar(&localRoot, "local", "", "updated local directory path")
		fs.StringVar(&remoteRoot, "remote", "", "updated remote directory path")
		fs.StringVar(&driveID, "remote-drive-id", "", "updated remote drive ID")
		fs.StringVar(&driveType, "remote-drive-type", "", "updated remote drive type")
		fs.StringVar(&remoteRootID, "remote-root-id", "", "updated remote root object ID")
		fs.StringVar(&mode, "mode", "", "updated sync mode: two_way, backup, or download")
		fs.BoolVar(&backupDelete, "backup-delete-remote", false, "mirror local deletes in backup mode")
		fs.BoolVar(&downloadDelete, "download-delete-local", false, "mirror remote deletes in download mode")
		fs.StringVar(&selectiveDefault, "selective-default", "", "updated selective sync default: include or exclude")
		registerSelectiveRuleFlags(fs, &includes, &includesAuto, &excludes)
		fs.BoolVar(&clearRules, "clear-rules", false, "replace selective sync rules with an empty list")
		fs.StringVar(&policy, "conflict-policy", "", "updated conflict policy")
		fs.IntVar(&pollInterval, "poll-interval", 0, "updated poll interval in seconds")
		fs.BoolVar(&paused, "paused", false, "updated paused state")
		if code, ok := parseFlags(fs, args[1:]); !ok {
			return code
		}
		id, err := resolveSingleID(fs.Args(), idFlag, "--id", "mapping ID")
		if err != nil {
			fmt.Fprintf(stderr, "syncctl mapping update: %v\n", err)
			return exitUsage
		}
		rules := parseSelectiveRuleFlags(includes, includesAuto, excludes)
		if clearRules && len(rules) > 0 {
			fmt.Fprintln(stderr, "syncctl mapping update: --clear-rules cannot be combined with --include, --include-auto, or --exclude")
			return exitUsage
		}
		visited := visitedFlags(fs)
		params := ipc.MappingUpdateParams{MappingID: id}
		updatedAny := false
		if visited["local"] {
			params.LocalRoot = &localRoot
			updatedAny = true
		}
		if visited["remote"] {
			params.RemoteRoot = &remoteRoot
			updatedAny = true
		}
		if visited["remote-drive-id"] {
			params.RemoteDriveID = &driveID
			updatedAny = true
		}
		if visited["remote-drive-type"] {
			params.RemoteDriveType = &driveType
			updatedAny = true
		}
		if visited["remote-root-id"] {
			params.RemoteRootID = &remoteRootID
			updatedAny = true
		}
		if visited["mode"] {
			params.Mode = &mode
			updatedAny = true
		}
		if visited["backup-delete-remote"] {
			params.BackupDeleteRemote = &backupDelete
			updatedAny = true
		}
		if visited["download-delete-local"] {
			params.DownloadDeleteLocal = &downloadDelete
			updatedAny = true
		}
		if visited["selective-default"] {
			val := strings.TrimSpace(selectiveDefault)
			if val == "" {
				fmt.Fprintln(stderr, "syncctl mapping update: --selective-default cannot be empty")
				return exitUsage
			}
			params.SelectiveDefault = &val
			updatedAny = true
		}
		if clearRules {
			empty := []ipc.SelectiveRuleDTO{}
			params.SelectiveRules = &empty
			updatedAny = true
		} else if len(rules) > 0 {
			params.SelectiveRules = &rules
			updatedAny = true
		}
		if visited["conflict-policy"] {
			params.ConflictPolicy = &policy
			updatedAny = true
		}
		if visited["poll-interval"] {
			if pollInterval < 0 {
				fmt.Fprintln(stderr, "syncctl mapping update: --poll-interval must be >= 0")
				return exitUsage
			}
			params.PollIntervalSec = &pollInterval
			updatedAny = true
		}
		if visited["paused"] {
			params.Paused = &paused
			updatedAny = true
		}
		if !updatedAny {
			fmt.Fprintln(stderr, "syncctl mapping update: at least one field to update is required")
			return exitUsage
		}
		var res ipc.MappingInfo
		if code := callRPC(ctx, opts, ipc.MethodMappingUpdate, params, &res, stderr); code != exitOK {
			return code
		}
		if opts.jsonOutput {
			return printJSON(stdout, res)
		}
		printMappingsTable(stdout, []ipc.MappingInfo{res})
		return exitOK

	case "delete":
		fs := newFlagSet("mapping delete", stderr)
		var idFlag string
		fs.StringVar(&idFlag, "id", "", "mapping ID (required)")
		if code, ok := parseFlags(fs, args[1:]); !ok {
			return code
		}
		id, err := resolveSingleID(fs.Args(), idFlag, "--id", "mapping ID")
		if err != nil {
			fmt.Fprintf(stderr, "syncctl mapping delete: %v\n", err)
			return exitUsage
		}
		if code := callRPC(ctx, opts, ipc.MethodMappingDelete, ipc.MappingIDParams{MappingID: id}, nil, stderr); code != exitOK {
			return code
		}
		if opts.jsonOutput {
			return printJSON(stdout, map[string]any{"deleted": true, "mapping_id": id})
		}
		fmt.Fprintf(stdout, "Deleted mapping %s\n", id)
		return exitOK

	case "pause":
		return runMappingToggle(ctx, opts, args[1:], "pause", ipc.MethodMappingPause, stdout, stderr)

	case "resume":
		return runMappingToggle(ctx, opts, args[1:], "resume", ipc.MethodMappingResume, stdout, stderr)

	default:
		fmt.Fprintf(stderr, "syncctl mapping: unknown action %q\n", args[0])
		return exitUsage
	}
}

func runMappingToggle(ctx context.Context, opts globalOptions, args []string, action, method string, stdout, stderr io.Writer) int {
	fs := newFlagSet("mapping "+action, stderr)
	var idFlag string
	fs.StringVar(&idFlag, "id", "", "mapping ID (required)")
	if code, ok := parseFlags(fs, args); !ok {
		return code
	}
	id, err := resolveSingleID(fs.Args(), idFlag, "--id", "mapping ID")
	if err != nil {
		fmt.Fprintf(stderr, "syncctl mapping %s: %v\n", action, err)
		return exitUsage
	}
	var res ipc.MappingInfo
	if code := callRPC(ctx, opts, method, ipc.MappingIDParams{MappingID: id}, &res, stderr); code != exitOK {
		return code
	}
	if opts.jsonOutput {
		return printJSON(stdout, res)
	}
	printMappingsTable(stdout, []ipc.MappingInfo{res})
	return exitOK
}

// --- Remote & rules commands ---

func runRemote(ctx context.Context, opts globalOptions, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprintln(stderr, "syncctl remote: action required (drives, sites, ls)")
		return exitUsage
	}
	switch args[0] {
	case "drives":
		fs := newFlagSet("remote drives", stderr)
		var params ipc.RemoteListDrivesParams
		fs.StringVar(&params.AccountID, "account", "", "account ID (required)")
		fs.StringVar(&params.SiteID, "site-id", "", "optional collaboration site ID")
		if code, ok := parseFlags(fs, args[1:]); !ok {
			return code
		}
		if !rejectExtraArgs(fs, stderr) {
			return exitUsage
		}
		params.AccountID = strings.TrimSpace(params.AccountID)
		params.SiteID = strings.TrimSpace(params.SiteID)
		if params.AccountID == "" {
			fmt.Fprintln(stderr, "syncctl remote drives: --account is required")
			return exitUsage
		}
		var res ipc.RemoteListDrivesResult
		if code := callRPC(ctx, opts, ipc.MethodRemoteListDrives, params, &res, stderr); code != exitOK {
			return code
		}
		if opts.jsonOutput {
			return printJSON(stdout, res)
		}
		printRemoteDrivesTable(stdout, res.Drives)
		return exitOK

	case "sites":
		fs := newFlagSet("remote sites", stderr)
		var params ipc.RemoteSearchSitesParams
		fs.StringVar(&params.AccountID, "account", "", "account ID (required)")
		fs.StringVar(&params.Query, "query", "", "site search query (required)")
		if code, ok := parseFlags(fs, args[1:]); !ok {
			return code
		}
		if !rejectExtraArgs(fs, stderr) {
			return exitUsage
		}
		params.AccountID = strings.TrimSpace(params.AccountID)
		params.Query = strings.TrimSpace(params.Query)
		if params.AccountID == "" || params.Query == "" {
			fmt.Fprintln(stderr, "syncctl remote sites: --account and --query are required")
			return exitUsage
		}
		var res ipc.RemoteSearchSitesResult
		if code := callRPC(ctx, opts, ipc.MethodRemoteSearchSites, params, &res, stderr); code != exitOK {
			return code
		}
		if opts.jsonOutput {
			return printJSON(stdout, res)
		}
		printRemoteSitesTable(stdout, res.Sites)
		return exitOK

	case "ls":
		fs := newFlagSet("remote ls", stderr)
		var params ipc.RemoteListTreeParams
		fs.StringVar(&params.AccountID, "account", "", "account ID (required)")
		fs.StringVar(&params.RemoteDriveID, "remote-drive-id", "", "optional remote drive ID")
		fs.StringVar(&params.RemoteDriveType, "remote-drive-type", "", "optional remote drive type")
		fs.StringVar(&params.RemoteRootID, "remote-root-id", "", "optional remote root object ID")
		fs.StringVar(&params.Path, "path", "", "remote path to list")
		fs.BoolVar(&params.Recursive, "recursive", false, "list entries recursively")
		if code, ok := parseFlags(fs, args[1:]); !ok {
			return code
		}
		if !rejectExtraArgs(fs, stderr) {
			return exitUsage
		}
		params.AccountID = strings.TrimSpace(params.AccountID)
		params.RemoteDriveID = strings.TrimSpace(params.RemoteDriveID)
		params.RemoteDriveType = strings.TrimSpace(params.RemoteDriveType)
		params.RemoteRootID = strings.TrimSpace(params.RemoteRootID)
		if params.AccountID == "" {
			fmt.Fprintln(stderr, "syncctl remote ls: --account is required")
			return exitUsage
		}
		var res ipc.RemoteListTreeResult
		if code := callRPC(ctx, opts, ipc.MethodRemoteListTree, params, &res, stderr); code != exitOK {
			return code
		}
		if opts.jsonOutput {
			return printJSON(stdout, res)
		}
		printRemoteTreeTable(stdout, res.Entries)
		return exitOK

	default:
		fmt.Fprintf(stderr, "syncctl remote: unknown action %q\n", args[0])
		return exitUsage
	}
}

func registerSelectiveRuleFlags(fs *flag.FlagSet, includes, includesAuto, excludes *stringListFlag) {
	fs.Var(includes, "include", "include relative path (repeatable)")
	fs.Var(includesAuto, "include-auto", "include relative path with auto_sync_new_children (repeatable)")
	fs.Var(excludes, "exclude", "exclude relative path (repeatable)")
}

func parseSelectiveRuleFlags(includes, includesAuto, excludes []string) []ipc.SelectiveRuleDTO {
	rules := make([]ipc.SelectiveRuleDTO, 0, len(includes)+len(includesAuto)+len(excludes))
	for _, p := range includes {
		rules = append(rules, ipc.SelectiveRuleDTO{RelPath: p, Rule: "include"})
	}
	for _, p := range includesAuto {
		rules = append(rules, ipc.SelectiveRuleDTO{RelPath: p, Rule: "include", AutoSyncNewChildren: true})
	}
	for _, p := range excludes {
		rules = append(rules, ipc.SelectiveRuleDTO{RelPath: p, Rule: "exclude"})
	}
	return rules
}

func runSelective(ctx context.Context, opts globalOptions, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprintln(stderr, "syncctl selective: action required (get, set)")
		return exitUsage
	}
	switch args[0] {
	case "get":
		fs := newFlagSet("selective get", stderr)
		var mappingFlag string
		fs.StringVar(&mappingFlag, "mapping", "", "mapping ID (required)")
		if code, ok := parseFlags(fs, args[1:]); !ok {
			return code
		}
		id, err := resolveSingleID(fs.Args(), mappingFlag, "--mapping", "mapping ID")
		if err != nil {
			fmt.Fprintf(stderr, "syncctl selective get: %v\n", err)
			return exitUsage
		}
		var res ipc.SelectiveSyncGetResult
		if code := callRPC(ctx, opts, ipc.MethodSelectiveSyncGet, ipc.SelectiveSyncGetParams{MappingID: id}, &res, stderr); code != exitOK {
			return code
		}
		if opts.jsonOutput {
			return printJSON(stdout, res)
		}
		printSelectiveTable(stdout, res)
		return exitOK

	case "set":
		fs := newFlagSet("selective set", stderr)
		var mappingFlag string
		var includes, includesAuto, excludes stringListFlag
		var clearRules bool
		fs.StringVar(&mappingFlag, "mapping", "", "mapping ID (required)")
		registerSelectiveRuleFlags(fs, &includes, &includesAuto, &excludes)
		fs.BoolVar(&clearRules, "clear", false, "replace rules with an empty list")
		if code, ok := parseFlags(fs, args[1:]); !ok {
			return code
		}
		if !rejectExtraArgs(fs, stderr) {
			return exitUsage
		}
		if strings.TrimSpace(mappingFlag) == "" {
			fmt.Fprintln(stderr, "syncctl selective set: --mapping is required")
			return exitUsage
		}
		rules := parseSelectiveRuleFlags(includes, includesAuto, excludes)
		if len(rules) == 0 && !clearRules {
			fmt.Fprintln(stderr, "syncctl selective set: provide --include, --include-auto, --exclude, or --clear")
			return exitUsage
		}
		if len(rules) > 0 && clearRules {
			fmt.Fprintln(stderr, "syncctl selective set: --clear cannot be combined with rule flags")
			return exitUsage
		}
		var res ipc.SelectiveSyncGetResult
		params := ipc.SelectiveSyncSetParams{MappingID: strings.TrimSpace(mappingFlag), Rules: rules}
		if code := callRPC(ctx, opts, ipc.MethodSelectiveSyncSet, params, &res, stderr); code != exitOK {
			return code
		}
		if opts.jsonOutput {
			return printJSON(stdout, res)
		}
		printSelectiveTable(stdout, res)
		return exitOK

	default:
		fmt.Fprintf(stderr, "syncctl selective: unknown action %q\n", args[0])
		return exitUsage
	}
}

func runIgnore(ctx context.Context, opts globalOptions, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprintln(stderr, "syncctl ignore: action required (get, set)")
		return exitUsage
	}
	switch args[0] {
	case "get":
		fs := newFlagSet("ignore get", stderr)
		var scopeFlag string
		fs.StringVar(&scopeFlag, "scope", "", `ignore rule scope ("global" or mapping ID)`)
		if code, ok := parseFlags(fs, args[1:]); !ok {
			return code
		}
		if fs.NArg() > 1 || (strings.TrimSpace(scopeFlag) != "" && fs.NArg() > 0) {
			fmt.Fprintln(stderr, "syncctl ignore get: pass at most one --scope or positional scope")
			return exitUsage
		}
		scope := strings.TrimSpace(scopeFlag)
		if scope == "" && fs.NArg() == 1 {
			scope = strings.TrimSpace(fs.Arg(0))
		}
		if scope == "" {
			scope = "global"
		}
		var res ipc.IgnoreGetResult
		if code := callRPC(ctx, opts, ipc.MethodIgnoreGet, ipc.IgnoreGetParams{Scope: scope}, &res, stderr); code != exitOK {
			return code
		}
		if opts.jsonOutput {
			return printJSON(stdout, res)
		}
		fmt.Fprintf(stdout, "Scope: %s\n", res.Scope)
		if res.Scope == "global" {
			fmt.Fprintf(stdout, "Respect .gitignore: %s\n", res.RespectGitignore)
			fmt.Fprintf(stdout, "Respect .syncignore: %s\n", res.RespectSyncignore)
		} else {
			fmt.Fprintf(stdout, "Respect .gitignore: %s (effective: %v)\n", res.RespectGitignore, res.EffectiveRespectGitignore)
			fmt.Fprintf(stdout, "Respect .syncignore: %s (effective: %v)\n", res.RespectSyncignore, res.EffectiveRespectSyncignore)
		}
		for _, pat := range res.Patterns {
			fmt.Fprintln(stdout, pat)
		}
		return exitOK

	case "set":
		fs := newFlagSet("ignore set", stderr)
		var scopeFlag string
		var patterns stringListFlag
		var clearRules bool
		var gitignoreFlag string
		var syncignoreFlag string
		fs.StringVar(&scopeFlag, "scope", "global", `ignore rule scope ("global" or mapping ID)`)
		fs.Var(&patterns, "pattern", "ignore glob pattern (repeatable)")
		fs.BoolVar(&clearRules, "clear", false, "replace ignore patterns with an empty list")
		fs.StringVar(&gitignoreFlag, "gitignore", "", "respect .gitignore files (enabled|disabled for global; inherit|enabled|disabled for mapping)")
		fs.StringVar(&syncignoreFlag, "syncignore", "", "ignore folders containing .syncignore (enabled|disabled for global; inherit|enabled|disabled for mapping)")
		if code, ok := parseFlags(fs, args[1:]); !ok {
			return code
		}
		if !rejectExtraArgs(fs, stderr) {
			return exitUsage
		}
		visited := visitedFlags(fs)
		hasPattern := len(patterns) > 0
		hasGitignore := visited["gitignore"]
		hasSyncignore := visited["syncignore"]
		if !hasPattern && !clearRules && !hasGitignore && !hasSyncignore {
			fmt.Fprintln(stderr, "syncctl ignore set: provide --pattern, --clear, --gitignore, or --syncignore")
			return exitUsage
		}
		if hasPattern && clearRules {
			fmt.Fprintln(stderr, "syncctl ignore set: --clear cannot be combined with --pattern")
			return exitUsage
		}
		scope := strings.TrimSpace(scopeFlag)
		if visited["scope"] && scope == "" {
			fmt.Fprintln(stderr, "syncctl ignore set: --scope cannot be empty")
			return exitUsage
		}
		if scope == "" {
			scope = "global"
		}
		params := ipc.IgnoreSetParams{Scope: scope}
		if clearRules {
			params.Patterns = []string{}
		} else if hasPattern {
			params.Patterns = append([]string{}, patterns...)
		}
		if hasGitignore {
			val := strings.TrimSpace(gitignoreFlag)
			if val == "" {
				fmt.Fprintln(stderr, "syncctl ignore set: --gitignore cannot be empty")
				return exitUsage
			}
			params.RespectGitignore = &val
		}
		if hasSyncignore {
			val := strings.TrimSpace(syncignoreFlag)
			if val == "" {
				fmt.Fprintln(stderr, "syncctl ignore set: --syncignore cannot be empty")
				return exitUsage
			}
			params.RespectSyncignore = &val
		}
		var res ipc.IgnoreGetResult
		if code := callRPC(ctx, opts, ipc.MethodIgnoreSet, params, &res, stderr); code != exitOK {
			return code
		}
		if opts.jsonOutput {
			return printJSON(stdout, res)
		}
		fmt.Fprintf(stdout, "Scope: %s (%d patterns, gitignore=%s, syncignore=%s)\n",
			res.Scope, len(res.Patterns), res.RespectGitignore, res.RespectSyncignore)
		for _, pat := range res.Patterns {
			fmt.Fprintln(stdout, pat)
		}
		return exitOK

	default:
		fmt.Fprintf(stderr, "syncctl ignore: unknown action %q\n", args[0])
		return exitUsage
	}
}

// --- Conflict & activity commands ---

func runConflict(ctx context.Context, opts globalOptions, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprintln(stderr, "syncctl conflict: action required (list, resolve, set-policy)")
		return exitUsage
	}
	switch args[0] {
	case "list":
		fs := newFlagSet("conflict list", stderr)
		var params ipc.ConflictListParams
		fs.StringVar(&params.MappingID, "mapping", "", "filter by mapping ID")
		fs.StringVar(&params.Status, "status", "", "filter by status (pending or resolved)")
		if code, ok := parseFlags(fs, args[1:]); !ok {
			return code
		}
		if !rejectExtraArgs(fs, stderr) {
			return exitUsage
		}
		var res ipc.ConflictListResult
		if code := callRPC(ctx, opts, ipc.MethodConflictList, params, &res, stderr); code != exitOK {
			return code
		}
		if opts.jsonOutput {
			return printJSON(stdout, res)
		}
		printConflictsTable(stdout, res.Conflicts)
		return exitOK

	case "resolve":
		fs := newFlagSet("conflict resolve", stderr)
		var idFlag, resolution string
		fs.StringVar(&idFlag, "id", "", "conflict ID (required)")
		fs.StringVar(&resolution, "resolution", "", "resolution: keep_local, keep_remote, or keep_both (required)")
		if code, ok := parseFlags(fs, args[1:]); !ok {
			return code
		}
		id, err := resolveSingleID(fs.Args(), idFlag, "--id", "conflict ID")
		if err != nil {
			fmt.Fprintf(stderr, "syncctl conflict resolve: %v\n", err)
			return exitUsage
		}
		if strings.TrimSpace(resolution) == "" {
			fmt.Fprintln(stderr, "syncctl conflict resolve: --resolution is required")
			return exitUsage
		}
		var res ipc.ConflictInfo
		params := ipc.ConflictResolveParams{ConflictID: id, Resolution: strings.TrimSpace(resolution)}
		if code := callRPC(ctx, opts, ipc.MethodConflictResolve, params, &res, stderr); code != exitOK {
			return code
		}
		if opts.jsonOutput {
			return printJSON(stdout, res)
		}
		printConflictsTable(stdout, []ipc.ConflictInfo{res})
		return exitOK

	case "set-policy":
		fs := newFlagSet("conflict set-policy", stderr)
		var params ipc.ConflictSetPolicyParams
		fs.StringVar(&params.MappingID, "mapping", "", `mapping ID (omit or "global" for default policy)`)
		fs.StringVar(&params.Policy, "policy", "", "policy: inherit, queue, or auto_rename (required)")
		if code, ok := parseFlags(fs, args[1:]); !ok {
			return code
		}
		if !rejectExtraArgs(fs, stderr) {
			return exitUsage
		}
		if strings.TrimSpace(params.Policy) == "" {
			fmt.Fprintln(stderr, "syncctl conflict set-policy: --policy is required")
			return exitUsage
		}
		var res ipc.ConflictSetPolicyParams
		if code := callRPC(ctx, opts, ipc.MethodConflictSetPolicy, params, &res, stderr); code != exitOK {
			return code
		}
		if opts.jsonOutput {
			return printJSON(stdout, res)
		}
		target := res.MappingID
		if target == "" {
			target = "global"
		}
		fmt.Fprintf(stdout, "Conflict policy for %s set to %s\n", target, res.Policy)
		return exitOK

	default:
		fmt.Fprintf(stderr, "syncctl conflict: unknown action %q\n", args[0])
		return exitUsage
	}
}

func runActivity(ctx context.Context, opts globalOptions, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 || args[0] != "list" {
		fmt.Fprintln(stderr, "syncctl activity: action required (list)")
		return exitUsage
	}
	fs := newFlagSet("activity list", stderr)
	var params ipc.ActivityListParams
	fs.StringVar(&params.MappingID, "mapping", "", "filter by mapping ID")
	fs.IntVar(&params.Limit, "limit", 0, "maximum number of events to return")
	fs.IntVar(&params.Offset, "offset", 0, "number of events to skip")
	if code, ok := parseFlags(fs, args[1:]); !ok {
		return code
	}
	if !rejectExtraArgs(fs, stderr) {
		return exitUsage
	}
	if params.Limit < 0 || params.Offset < 0 {
		fmt.Fprintln(stderr, "syncctl activity list: --limit and --offset must be >= 0")
		return exitUsage
	}
	var res ipc.ActivityListResult
	if code := callRPC(ctx, opts, ipc.MethodActivityList, params, &res, stderr); code != exitOK {
		return code
	}
	if opts.jsonOutput {
		return printJSON(stdout, res)
	}
	printActivitiesTable(stdout, res.Activities)
	return exitOK
}

// --- Sync control commands ---

func runSync(ctx context.Context, opts globalOptions, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprintln(stderr, "syncctl sync: action required (scan, pause-all, resume-all, retry-all)")
		return exitUsage
	}
	switch args[0] {
	case "scan":
		fs := newFlagSet("sync scan", stderr)
		var mappingFlag string
		fs.StringVar(&mappingFlag, "mapping", "", "optional mapping ID (omit to scan all)")
		if code, ok := parseFlags(fs, args[1:]); !ok {
			return code
		}
		if fs.NArg() > 1 || (strings.TrimSpace(mappingFlag) != "" && fs.NArg() > 0) {
			fmt.Fprintln(stderr, "syncctl sync scan: pass at most one --mapping or positional mapping ID")
			return exitUsage
		}
		id := strings.TrimSpace(mappingFlag)
		if id == "" && fs.NArg() == 1 {
			id = strings.TrimSpace(fs.Arg(0))
		}
		if code := callRPC(ctx, opts, ipc.MethodSyncTriggerScan, ipc.SyncTriggerScanParams{MappingID: id}, nil, stderr); code != exitOK {
			return code
		}
		if opts.jsonOutput {
			return printJSON(stdout, map[string]any{"triggered": true, "mapping_id": id})
		}
		if id == "" {
			fmt.Fprintln(stdout, "Triggered scan for all active mappings")
		} else {
			fmt.Fprintf(stdout, "Triggered scan for mapping %s\n", id)
		}
		return exitOK

	case "pause-all":
		return runSimpleSyncAction(ctx, opts, args[1:], "pause-all", ipc.MethodSyncPauseAll, "Paused all mappings", stdout, stderr)
	case "resume-all":
		return runSimpleSyncAction(ctx, opts, args[1:], "resume-all", ipc.MethodSyncResumeAll, "Resumed all mappings", stdout, stderr)
	case "retry-all":
		return runSimpleSyncAction(ctx, opts, args[1:], "retry-all", ipc.MethodSyncRetryAll, "Retried all mappings", stdout, stderr)
	default:
		fmt.Fprintf(stderr, "syncctl sync: unknown action %q\n", args[0])
		return exitUsage
	}
}

func runSimpleSyncAction(ctx context.Context, opts globalOptions, args []string, action, method, message string, stdout, stderr io.Writer) int {
	fs := newFlagSet("sync "+action, stderr)
	if code, ok := parseFlags(fs, args); !ok {
		return code
	}
	if !rejectExtraArgs(fs, stderr) {
		return exitUsage
	}
	if code := callRPC(ctx, opts, method, nil, nil, stderr); code != exitOK {
		return code
	}
	if opts.jsonOutput {
		return printJSON(stdout, map[string]any{"ok": true, "action": action})
	}
	fmt.Fprintln(stdout, message)
	return exitOK
}

// --- Text formatters ---

func printStartOAuth(w io.Writer, res ipc.StartOAuthResult) {
	fmt.Fprintf(w, "Session ID:   %s\n", res.SessionID)
	fmt.Fprintf(w, "Account ID:   %s\n", res.AccountID)
	fmt.Fprintf(w, "Mode:         %s\n", res.Mode)
	fmt.Fprintf(w, "Auth URL:     %s\n", res.AuthURL)
	fmt.Fprintf(w, "Redirect URL: %s\n", res.RedirectURL)
	if res.State != "" {
		fmt.Fprintf(w, "State:        %s\n", res.State)
	}
	if res.FallbackReason != "" {
		fmt.Fprintf(w, "Fallback:     %s\n", res.FallbackReason)
	}
}

func parseOptionalProxyFlags(visited map[string]bool, mode, addr, user, pass, passEnv string, clearPass bool) (*ipc.ProxyInput, string, error) {
	anySet := visited["proxy-mode"] || visited["proxy-address"] || visited["proxy-user"] || visited["proxy-pass"] || visited["proxy-pass-env"] || clearPass
	if !anySet {
		return nil, "", nil
	}
	if !visited["proxy-mode"] || strings.TrimSpace(mode) == "" {
		return nil, "", errors.New("--proxy-mode is required when specifying proxy flags")
	}
	if (visited["proxy-pass"] || visited["proxy-pass-env"]) && clearPass {
		return nil, "", errors.New("cannot specify both --proxy-pass/--proxy-pass-env and --proxy-clear-pass")
	}
	resolvedPass, err := resolveSecret(pass, visited["proxy-pass"], passEnv, visited["proxy-pass-env"], "--proxy-pass", "--proxy-pass-env")
	if err != nil {
		return nil, "", err
	}
	return &ipc.ProxyInput{
		Mode:          strings.TrimSpace(mode),
		Address:       strings.TrimSpace(addr),
		Username:      strings.TrimSpace(user),
		Password:      resolvedPass,
		ClearPassword: clearPass,
	}, resolvedPass, nil
}

func formatAccountProxy(p ipc.ProxyInfo) string {
	mode := strings.ToLower(strings.TrimSpace(p.Mode))
	if mode == "" || mode == "direct" {
		return "direct"
	}
	if p.Username != "" {
		return fmt.Sprintf("%s://%s@%s", mode, p.Username, p.Address)
	}
	return fmt.Sprintf("%s://%s", mode, p.Address)
}

func printAccountsTable(w io.Writer, accounts []ipc.AccountInfo) {
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "ID\tPROVIDER\tNAME\tSTATUS\tPROXY")
	for _, a := range accounts {
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\n", a.ID, a.Provider, a.DisplayName, a.Status, formatAccountProxy(a.Proxy))
	}
	_ = tw.Flush()
}

func formatMappingSpace(m ipc.MappingInfo) string {
	var parts []string
	if m.RemoteDriveType != "" {
		parts = append(parts, m.RemoteDriveType)
	}
	if m.RemoteDriveID != "" {
		parts = append(parts, "drive="+m.RemoteDriveID)
	}
	if m.RemoteRootID != "" {
		parts = append(parts, "root="+m.RemoteRootID)
	}
	return strings.Join(parts, ",")
}

func printMappingsTable(w io.Writer, mappings []ipc.MappingInfo) {
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "ID\tACCOUNT\tMODE\tSELECTIVE\tDL_DEL_LOCAL\tSTATUS\tPAUSED\tSPACE\tLOCAL\tREMOTE")
	for _, m := range mappings {
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%v\t%s\t%v\t%s\t%s\t%s\n",
			m.ID, m.AccountID, m.Mode, m.SelectiveDefault, m.DownloadDeleteLocal, m.Status, m.Paused, formatMappingSpace(m), m.LocalRoot, m.RemoteRoot)
	}
	_ = tw.Flush()
}

func printRemoteDrivesTable(w io.Writer, drives []ipc.RemoteDriveInfo) {
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "ID\tTYPE\tROOT_ID\tNAME\tOWNER\tREAD_ONLY\tSHARED\tDEFAULT")
	for _, d := range drives {
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%v\t%v\t%v\n",
			d.ID, d.DriveType, d.RootID, d.Name, d.Owner, d.ReadOnly, d.IsShared, d.IsDefault)
	}
	_ = tw.Flush()
}

func printRemoteSitesTable(w io.Writer, sites []ipc.RemoteSiteInfo) {
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "ID\tNAME\tWEB_URL")
	for _, s := range sites {
		fmt.Fprintf(tw, "%s\t%s\t%s\n", s.ID, s.Name, s.WebURL)
	}
	_ = tw.Flush()
}

func printRemoteTreeTable(w io.Writer, entries []ipc.RemoteTreeEntry) {
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "TYPE\tSIZE\tREAD_ONLY\tOWNER\tPATH")
	for _, e := range entries {
		kind := "file"
		if e.IsDir {
			kind = "dir"
		}
		fmt.Fprintf(tw, "%s\t%d\t%v\t%s\t%s\n", kind, e.Size, e.ReadOnly, e.Owner, e.RelPath)
	}
	_ = tw.Flush()
}

func printSelectiveTable(w io.Writer, res ipc.SelectiveSyncGetResult) {
	fmt.Fprintf(w, "Mapping: %s\n", res.MappingID)
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "RULE\tAUTO_NEW\tPATH")
	for _, r := range res.Rules {
		fmt.Fprintf(tw, "%s\t%v\t%s\n", r.Rule, r.AutoSyncNewChildren, r.RelPath)
	}
	_ = tw.Flush()
}

func printConflictsTable(w io.Writer, conflicts []ipc.ConflictInfo) {
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "ID\tMAPPING\tSTATUS\tRESOLUTION\tKIND\tPATH")
	for _, c := range conflicts {
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\n",
			c.ID, c.MappingID, c.Status, c.Resolution, c.Kind, c.RelPath)
	}
	_ = tw.Flush()
}

func printActivitiesTable(w io.Writer, activities []ipc.ActivityInfo) {
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "ID\tTIME\tMAPPING\tKIND\tPATH\tMESSAGE")
	for _, a := range activities {
		fmt.Fprintf(tw, "%d\t%s\t%s\t%s\t%s\t%s\n",
			a.ID, a.CreatedAt.Format(time.RFC3339), a.MappingID, a.Kind, a.RelPath, a.Message)
	}
	_ = tw.Flush()
}

func printUsage(w io.Writer) {
	fmt.Fprint(w, `Usage: syncctl [global flags] <command> [args]

Global flags (accepted before or after commands):
  --endpoint <path>    IPC endpoint override (named pipe or Unix domain socket)
  --json               output structured JSON (NDJSON lines for watch)
  --timeout <dur>      RPC timeout (default 30s)

Commands:
  ping
  status
  watch [--events e1,e2] [--count N]
  shutdown

  account list
  account start-oauth --provider <p> [--id <id>] [--name <n>] [--client-id <id>] [--client-secret <s> | --client-secret-env <ENV>] [--auth-url <u>] [--token-url <u>] [--region <r>] [--tenant <t>] [--listen-addr <a>] [--headless] [--proxy-mode <direct|http|socks5> --proxy-address <host:port> [--proxy-user <u>] [--proxy-pass <p> | --proxy-pass-env <ENV>]]
  account complete-oauth --session <id> --code <code-or-url>
  account add-webdav --url <url> [--id <id>] [--name <n>] [--vendor <v>] [--user <u>] [--pass <p> | --pass-env <ENV>] [--bearer <t> | --bearer-env <ENV>] [--proxy-mode <direct|http|socks5> --proxy-address <host:port> [--proxy-user <u>] [--proxy-pass <p> | --proxy-pass-env <ENV>]]
  account reauth --id <id> [OAuth, WebDAV, or proxy flags]
  account set-proxy --id <id> --mode <direct|http|socks5> [--address <host:port>] [--user <u>] [--pass <p> | --pass-env <ENV>] [--clear-pass]
  account remove --id <id>

  mapping list [--account <id>]
  mapping create --account <id> --local <dir> --mode <two_way|backup|download> [--id <id>] [--remote <path>] [--remote-drive-id <id>] [--remote-drive-type <t>] [--remote-root-id <id>] [--backup-delete-remote] [--download-delete-local] [--selective-default <include|exclude>] [--include <p>] [--include-auto <p>] [--exclude <p>] [--conflict-policy <p>] [--poll-interval <sec>] [--paused]
  mapping update --id <id> [--local <dir>] [--remote <path>] [--remote-drive-id <id>] [--remote-drive-type <t>] [--remote-root-id <id>] [--mode <two_way|backup|download>] [--backup-delete-remote[=bool]] [--download-delete-local[=bool]] [--selective-default <include|exclude>] [--conflict-policy <p>] [--poll-interval <sec>] [--paused[=bool]] [--include <p> | --include-auto <p> | --exclude <p> | --clear-rules]
  mapping delete --id <id>
  mapping pause --id <id>
  mapping resume --id <id>

  remote drives --account <id> [--site-id <id>]
  remote sites --account <id> --query <q>
  remote ls --account <id> [--remote-drive-id <id>] [--remote-drive-type <t>] [--remote-root-id <id>] [--path <path>] [--recursive]
  selective get --mapping <id>
  selective set --mapping <id> (--include <p> | --include-auto <p> | --exclude <p> | --clear)
  ignore get [--scope <global|mapping_id>]
  ignore set [--scope <global|mapping_id>] [--pattern <glob> | --clear] [--gitignore <inherit|enabled|disabled>] [--syncignore <inherit|enabled|disabled>]

  conflict list [--mapping <id>] [--status <pending|resolved>]
  conflict resolve --id <id> --resolution <keep_local|keep_remote|keep_both>
  conflict set-policy [--mapping <id>] --policy <inherit|queue|auto_rename>
  activity list [--mapping <id>] [--limit <N>] [--offset <N>]

  sync scan [--mapping <id>]
  sync pause-all
  sync resume-all
  sync retry-all
`)
}
