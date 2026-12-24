package engine

import (
	"context"
	"errors"
	"math/rand/v2"
	"time"

	"insync-alt/internal/backend"
)

const (
	defaultBackoffBase       = 1 * time.Second
	defaultBackoffMax        = 5 * time.Minute
	defaultBackoffMultiplier = 2.0
	defaultBackoffJitter     = 0.20
	defaultMaxRetries        = 5
)

// BackoffPolicy computes exponential retry delays with symmetric jitter and Retry-After clamping.
type BackoffPolicy struct {
	BaseDelay   time.Duration
	MaxDelay    time.Duration
	Multiplier  float64
	JitterRatio float64
	MaxRetries  int
	RandFloat64 func() float64
}

// DefaultBackoffPolicy returns the standard policy (1s base, 2x multiplier, 5m max, ±20% jitter, 5 retries).
func DefaultBackoffPolicy() BackoffPolicy {
	return BackoffPolicy{
		BaseDelay:   defaultBackoffBase,
		MaxDelay:    defaultBackoffMax,
		Multiplier:  defaultBackoffMultiplier,
		JitterRatio: defaultBackoffJitter,
		MaxRetries:  defaultMaxRetries,
	}
}

func (p BackoffPolicy) normalized() BackoffPolicy {
	if p.BaseDelay == 0 && p.MaxDelay == 0 && p.Multiplier == 0 && p.JitterRatio == 0 && p.MaxRetries == 0 {
		return DefaultBackoffPolicy()
	}
	if p.BaseDelay <= 0 {
		p.BaseDelay = defaultBackoffBase
	}
	if p.MaxDelay <= 0 {
		p.MaxDelay = defaultBackoffMax
	}
	if p.MaxDelay < p.BaseDelay {
		p.MaxDelay = p.BaseDelay
	}
	if p.Multiplier <= 1.0 {
		p.Multiplier = defaultBackoffMultiplier
	}
	if p.JitterRatio < 0 {
		p.JitterRatio = 0
	} else if p.JitterRatio > 1.0 {
		p.JitterRatio = 1.0
	}
	if p.MaxRetries == 0 {
		p.MaxRetries = defaultMaxRetries
	} else if p.MaxRetries < 0 {
		p.MaxRetries = 0
	}
	return p
}

// NextDelay returns the backoff duration for the zero-based retry attempt, overridden by
// max(backoff, retryAfter) when retryAfter > 0.
func (p BackoffPolicy) NextDelay(attempt int, retryAfter time.Duration) time.Duration {
	cfg := p.normalized()
	if attempt < 0 {
		attempt = 0
	}

	delayFloat := float64(cfg.BaseDelay)
	maxFloat := float64(cfg.MaxDelay)
	for i := 0; i < attempt; i++ {
		delayFloat *= cfg.Multiplier
		if delayFloat >= maxFloat {
			delayFloat = maxFloat
			break
		}
	}

	if cfg.JitterRatio > 0 {
		rnd := rand.Float64()
		if cfg.RandFloat64 != nil {
			rnd = cfg.RandFloat64()
		}
		if rnd < 0 {
			rnd = 0
		} else if rnd > 1 {
			rnd = 1
		}
		factor := 1.0 + (2.0*rnd-1.0)*cfg.JitterRatio
		delayFloat *= factor
	}

	delay := time.Duration(delayFloat)
	if delay < 0 {
		delay = 0
	}
	if retryAfter > 0 && delay < retryAfter {
		delay = retryAfter
	}
	return delay
}

func classifyRetryableError(err error) (time.Duration, bool) {
	if err == nil {
		return 0, false
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return 0, false
	}
	var rl *backend.ErrRateLimit
	if errors.As(err, &rl) {
		return rl.RetryAfter, true
	}
	if errors.Is(err, backend.ErrTransient) {
		return 0, true
	}
	return 0, false
}

func withRetry(ctx context.Context, policy BackoffPolicy, fn func() error) error {
	cfg := policy.normalized()
	for attempt := 0; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := fn()
		if err == nil {
			return nil
		}
		retryAfter, retryable := classifyRetryableError(err)
		if !retryable || attempt >= cfg.MaxRetries {
			return err
		}
		delay := cfg.NextDelay(attempt, retryAfter)
		if delay <= 0 {
			continue
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}
