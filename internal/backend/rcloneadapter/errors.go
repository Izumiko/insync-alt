package rcloneadapter

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"insync-alt/internal/backend"

	dropboxauth "github.com/dropbox/dropbox-sdk-go-unofficial/v6/dropbox/auth"
	onedriveapi "github.com/rclone/rclone/backend/onedrive/api"
	webdavapi "github.com/rclone/rclone/backend/webdav/api"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/fserrors"
	"github.com/rclone/rclone/lib/pacer"
	"golang.org/x/oauth2"
	"google.golang.org/api/googleapi"
)

func parseRetryAfter(headerVal string, now time.Time) time.Duration {
	s := strings.TrimSpace(headerVal)
	if s == "" {
		return 0
	}
	if secs, err := strconv.Atoi(s); err == nil {
		if secs <= 0 {
			return 0
		}
		return time.Duration(secs) * time.Second
	}
	if t, err := http.ParseTime(s); err == nil {
		d := t.Sub(now)
		if d <= 0 {
			return 0
		}
		return d
	}
	return 0
}

func mapError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}

	if retryAt := fserrors.RetryAfterErrorTime(err); !retryAt.IsZero() {
		d := time.Until(retryAt)
		if d < 0 {
			d = 0
		}
		return &backend.ErrRateLimit{RetryAfter: d, Err: err}
	}
	if d, ok := pacer.IsRetryAfter(err); ok {
		if d < 0 {
			d = 0
		}
		return &backend.ErrRateLimit{RetryAfter: d, Err: err}
	}

	var gErr *googleapi.Error
	if errors.As(err, &gErr) {
		switch gErr.Code {
		case http.StatusTooManyRequests:
			return &backend.ErrRateLimit{
				RetryAfter: parseRetryAfter(gErr.Header.Get("Retry-After"), time.Now()),
				Err:        err,
			}
		case http.StatusForbidden:
			if isGoogleRateLimit(gErr) {
				return &backend.ErrRateLimit{
					RetryAfter: parseRetryAfter(gErr.Header.Get("Retry-After"), time.Now()),
					Err:        err,
				}
			}
			return fmt.Errorf("%w: %w", backend.ErrPermissionDenied, err)
		case http.StatusUnauthorized:
			return fmt.Errorf("%w: %w", backend.ErrAuthRequired, err)
		case http.StatusNotFound:
			return fmt.Errorf("%w: %w", backend.ErrNotFound, err)
		default:
			if isTransientHTTPStatus(gErr.Code) {
				return fmt.Errorf("%w: %w", backend.ErrTransient, err)
			}
		}
	}

	var davErr *webdavapi.Error
	if errors.As(err, &davErr) {
		switch davErr.StatusCode {
		case http.StatusTooManyRequests:
			return &backend.ErrRateLimit{Err: err}
		case http.StatusUnauthorized:
			return fmt.Errorf("%w: %w", backend.ErrAuthRequired, err)
		case http.StatusForbidden:
			return fmt.Errorf("%w: %w", backend.ErrPermissionDenied, err)
		case http.StatusNotFound:
			return fmt.Errorf("%w: %w", backend.ErrNotFound, err)
		default:
			if isTransientHTTPStatus(davErr.StatusCode) {
				return fmt.Errorf("%w: %w", backend.ErrTransient, err)
			}
		}
	}

	var odErr *onedriveapi.Error
	if errors.As(err, &odErr) && odErr != nil {
		switch strings.ToLower(strings.TrimSpace(odErr.ErrorInfo.Code)) {
		case "invalidauthenticationtoken", "unauthenticated":
			return fmt.Errorf("%w: %w", backend.ErrAuthRequired, err)
		case "accessdenied":
			return fmt.Errorf("%w: %w", backend.ErrPermissionDenied, err)
		case "itemnotfound":
			return fmt.Errorf("%w: %w", backend.ErrNotFound, err)
		case "activitylimitreached", "throttledrequest":
			return &backend.ErrRateLimit{Err: err}
		case "servicenotavailable", "generalexception", "resourcemodified":
			return fmt.Errorf("%w: %w", backend.ErrTransient, err)
		}
	}

	var dbxRate dropboxauth.RateLimitAPIError
	if errors.As(err, &dbxRate) {
		return mapDropboxRateLimit(err, dbxRate.RateLimitError)
	}
	var dbxRatePtr *dropboxauth.RateLimitAPIError
	if errors.As(err, &dbxRatePtr) && dbxRatePtr != nil {
		return mapDropboxRateLimit(err, dbxRatePtr.RateLimitError)
	}
	var dbxAuthAPI dropboxauth.AuthAPIError
	var dbxAuthAPIPtr *dropboxauth.AuthAPIError
	if errors.As(err, &dbxAuthAPI) || (errors.As(err, &dbxAuthAPIPtr) && dbxAuthAPIPtr != nil) {
		return fmt.Errorf("%w: %w", backend.ErrAuthRequired, err)
	}
	var dbxAccess dropboxauth.AccessAPIError
	var dbxAccessPtr *dropboxauth.AccessAPIError
	if errors.As(err, &dbxAccess) || (errors.As(err, &dbxAccessPtr) && dbxAccessPtr != nil) {
		return fmt.Errorf("%w: %w", backend.ErrPermissionDenied, err)
	}
	var dbxServer dropboxauth.ServerError
	var dbxServerPtr *dropboxauth.ServerError
	if errors.As(err, &dbxServer) || (errors.As(err, &dbxServerPtr) && dbxServerPtr != nil) {
		return fmt.Errorf("%w: %w", backend.ErrTransient, err)
	}

	var oauthErr *oauth2.RetrieveError
	if errors.As(err, &oauthErr) && oauthErr.Response != nil {
		switch oauthErr.Response.StatusCode {
		case http.StatusBadRequest, http.StatusUnauthorized:
			return fmt.Errorf("%w: %w", backend.ErrAuthRequired, err)
		case http.StatusTooManyRequests:
			return &backend.ErrRateLimit{
				RetryAfter: parseRetryAfter(oauthErr.Response.Header.Get("Retry-After"), time.Now()),
				Err:        err,
			}
		default:
			if isTransientHTTPStatus(oauthErr.Response.StatusCode) {
				return fmt.Errorf("%w: %w", backend.ErrTransient, err)
			}
		}
	}

	if errors.Is(err, fs.ErrorObjectNotFound) || errors.Is(err, fs.ErrorDirNotFound) {
		return fmt.Errorf("%w: %w", backend.ErrNotFound, err)
	}
	if errors.Is(err, fs.ErrorPermissionDenied) {
		return fmt.Errorf("%w: %w", backend.ErrPermissionDenied, err)
	}

	if fserrors.IsRetryError(err) || fserrors.ShouldRetry(err) {
		return fmt.Errorf("%w: %w", backend.ErrTransient, err)
	}

	return err
}

func isTransientHTTPStatus(code int) bool {
	switch code {
	case http.StatusLocked, // 423
		http.StatusTooEarly,            // 425
		http.StatusInternalServerError, // 500
		http.StatusBadGateway,          // 502
		http.StatusServiceUnavailable,  // 503
		http.StatusGatewayTimeout,      // 504
		509:                            // Bandwidth Limit Exceeded
		return true
	default:
		return false
	}
}

func isGoogleRateLimit(gErr *googleapi.Error) bool {
	for _, item := range gErr.Errors {
		if item.Reason == "rateLimitExceeded" || item.Reason == "userRateLimitExceeded" {
			return true
		}
	}
	return false
}

func mapDropboxRateLimit(err error, rl *dropboxauth.RateLimitError) error {
	var retryAfter time.Duration
	if rl != nil && rl.RetryAfter > 0 {
		retryAfter = time.Duration(rl.RetryAfter) * time.Second
	}
	return &backend.ErrRateLimit{RetryAfter: retryAfter, Err: err}
}
