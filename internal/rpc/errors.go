package rpc

import (
	"encoding/json"
	"errors"
	"net/url"
	"regexp"
	"sort"
	"strings"

	"insync-alt/internal/backend"
	"insync-alt/internal/backend/credentials"
	"insync-alt/internal/backend/rcloneadapter"
	"insync-alt/internal/state"
	"insync-alt/pkg/ipc"
)

const redactedToken = "[REDACTED]"

var (
	jsonSecretRe  = regexp.MustCompile(`(?i)"(access_token|refresh_token|token_json|client_secret|bearer_token|webdav_pass|webdav_bearer_token|proxy_password|proxy_pass|password|token)"\s*:\s*"(?:[^"\\]|\\.)*"`)
	querySecretRe = regexp.MustCompile(`(?i)\b(access_token|refresh_token|client_secret|bearer_token|webdav_pass|webdav_bearer_token|proxy_password|proxy_pass|password|token|code)=[^&\s"']+`)
	authHeaderRe  = regexp.MustCompile(`(?i)(authorization["']?\s*[:=]\s*["']?(?:bearer|basic)\s+)[^\s"',]+`)
	authSchemeRe  = regexp.MustCompile(`(?i)\b(bearer|basic)\s+[A-Za-z0-9._~+/=-]{8,}`)
	urlUserinfoRe = regexp.MustCompile(`([a-zA-Z][a-zA-Z0-9+.-]*://)[^/\s@]+@`)
)

func rpcError(code int, msg string, extraSecrets ...string) *ipc.RPCError {
	return &ipc.RPCError{
		Code:    code,
		Message: redactMessage(msg, extraSecrets...),
	}
}

func toRPCError(err error, extraSecrets ...string) *ipc.RPCError {
	if err == nil {
		return nil
	}

	var existing *ipc.RPCError
	if errors.As(err, &existing) {
		return &ipc.RPCError{
			Code:    existing.Code,
			Message: redactMessage(existing.Message, extraSecrets...),
			Data:    existing.Data,
		}
	}

	var code int
	var rl *backend.ErrRateLimit
	switch {
	case errors.Is(err, state.ErrNotFound),
		errors.Is(err, backend.ErrNotFound),
		errors.Is(err, credentials.ErrNotFound):
		code = ipc.CodeNotFound
	case errors.Is(err, state.ErrPathOverlap):
		code = ipc.CodePathOverlap
	case errors.Is(err, state.ErrInvalidArgument),
		errors.Is(err, rcloneadapter.ErrInvalidProxy):
		code = ipc.CodeInvalidParams
	case errors.Is(err, backend.ErrAuthRequired):
		code = ipc.CodeAuthRequired
	case errors.Is(err, backend.ErrPermissionDenied):
		code = ipc.CodePermissionDenied
	case errors.As(err, &rl):
		code = ipc.CodeRateLimited
	case errors.Is(err, backend.ErrTransient):
		code = ipc.CodeTransient
	default:
		lower := strings.ToLower(err.Error())
		switch {
		case strings.Contains(lower, "is paused"):
			code = ipc.CodePaused
		case strings.Contains(lower, "keep_remote resolution is forbidden"),
			strings.Contains(lower, "keep_local resolution is forbidden"),
			strings.Contains(lower, "conflict ") && strings.Contains(lower, "already "):
			code = ipc.CodeConflict
		default:
			code = ipc.CodeInternalError
		}
	}

	return rpcError(code, err.Error(), extraSecrets...)
}

func redactMessage(msg string, extraSecrets ...string) string {
	out := msg
	seen := make(map[string]struct{}, len(extraSecrets)*3)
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
	for _, secret := range extraSecrets {
		if secret == "" {
			continue
		}
		add(secret)
		add(url.QueryEscape(secret))
		add(url.PathEscape(secret))
	}
	sort.Slice(expanded, func(i, j int) bool {
		return len(expanded[i]) > len(expanded[j])
	})
	for _, secret := range expanded {
		out = strings.ReplaceAll(out, secret, redactedToken)
	}
	out = jsonSecretRe.ReplaceAllString(out, `"$1":"`+redactedToken+`"`)
	out = querySecretRe.ReplaceAllString(out, `$1=`+redactedToken)
	out = authHeaderRe.ReplaceAllString(out, `$1`+redactedToken)
	out = authSchemeRe.ReplaceAllString(out, `$1 `+redactedToken)
	out = urlUserinfoRe.ReplaceAllString(out, `${1}`+redactedToken+`@`)
	return out
}

func secretsFromCredentials(c credentials.Credentials) []string {
	var out []string
	add := func(s string) {
		if s != "" {
			out = append(out, s)
		}
	}
	add(c.WebDAVPass)
	add(c.WebDAVBearerToken)
	add(c.ProxyPassword)
	add(c.ClientSecret)
	add(c.TokenJSON)
	if c.TokenJSON != "" {
		var tok struct {
			AccessToken  string `json:"access_token"`
			RefreshToken string `json:"refresh_token"`
		}
		if err := json.Unmarshal([]byte(c.TokenJSON), &tok); err == nil {
			add(tok.AccessToken)
			add(tok.RefreshToken)
		}
	}
	return out
}
