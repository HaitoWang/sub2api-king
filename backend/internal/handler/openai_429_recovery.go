package handler

import (
	"context"
	"net/http"
	"sync"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"go.uber.org/zap"
)

const (
	openAI429RecoveryKey        = "openai429Recovery"
	openAI429RecoveryWindow     = 30 * time.Second
	openAI429RecoveryMaxRetries = 10
)

// The budget belongs to one downstream request (one turn for WS). Account
// health resets and account switches cannot renew it. The deadline bounds
// scheduling and retry starts, never an already running successful generation.
type openAI429Recovery struct {
	mu              sync.Mutex
	configuredLimit *int
	deadline        time.Time
	retries         int
	limit           int
	lastErr         *service.UpstreamFailoverError
}

func openAI429RecoveryFor(c *gin.Context) *openAI429Recovery {
	if value, ok := c.Get(openAI429RecoveryKey); ok {
		budget, valid := value.(*openAI429Recovery)
		if !valid {
			panic("invalid OpenAI 429 recovery context")
		}
		return budget
	}
	budget := &openAI429Recovery{}
	c.Set(openAI429RecoveryKey, budget)
	return budget
}

func (b *openAI429Recovery) allow(account *service.Account, err *service.UpstreamFailoverError, sameAccountCount, retryLimit int, now time.Time) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.deadline.IsZero() {
		if account == nil || !account.IsOpenAIOAuthLike() || err == nil || err.StatusCode != http.StatusTooManyRequests {
			return true
		}
		b.deadline = now.Add(openAI429RecoveryWindow)
		maxRetries := openAI429RecoveryMaxRetries
		if b.configuredLimit != nil {
			maxRetries = *b.configuredLimit
		}
		b.limit = min(maxRetries, retryLimit)
	}
	b.lastErr = err
	if retryLimit <= 0 || b.retries >= b.limit || !now.Before(b.deadline) {
		return false
	}
	// Freeze the earliest deadline; a fresh account-level error may shorten it
	// but must never extend the downstream request's recovery window.
	if !err.SameAccountRetryDeadline.IsZero() && err.SameAccountRetryDeadline.Before(b.deadline) {
		b.deadline = err.SameAccountRetryDeadline
	}
	if !now.Before(b.deadline) {
		return false
	}
	err.SameAccountRetryDeadline = b.deadline
	if sameAccountRetryAllowed(err, sameAccountCount, retryLimit) {
		if !now.Add(sameAccountRetryDelayFor(err, sameAccountCount+1)).Before(b.deadline) {
			return false
		}
	}
	b.retries++
	return true
}

func (b *openAI429Recovery) expired(now time.Time) *service.UpstreamFailoverError {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.deadline.IsZero() && !now.Before(b.deadline) {
		return b.lastErr
	}
	return nil
}

func (b *openAI429Recovery) selectionContext(ctx context.Context) (context.Context, context.CancelFunc) {
	b.mu.Lock()
	deadline := b.deadline
	b.mu.Unlock()
	if deadline.IsZero() {
		return ctx, func() {}
	}
	return context.WithDeadline(ctx, deadline)
}

func (b *openAI429Recovery) waitTimeout(timeout time.Duration, now time.Time) time.Duration {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.deadline.IsZero() {
		return timeout
	}
	// A nonpositive timeout means "use default" to the concurrency helper.
	// Keep an expired budget positive so it cannot become a fresh long wait.
	remaining := max(time.Nanosecond, b.deadline.Sub(now))
	if timeout <= 0 || remaining < timeout {
		return remaining
	}
	return timeout
}

func (b *openAI429Recovery) reset() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.deadline = time.Time{}
	b.configuredLimit = nil
	b.retries, b.limit, b.lastErr = 0, 0, nil
}

func (h *OpenAIGatewayHandler) endExpiredOpenAI429Recovery(c *gin.Context, streamStarted bool) bool {
	if err := openAI429RecoveryFor(c).expired(time.Now()); err != nil {
		if !failoverClientGone(c) {
			requestLogger(c, "handler.openai_gateway").Warn("openai.429_recovery_deadline_exhausted")
			h.handleFailoverExhausted(c, err, streamStarted)
		}
		return true
	}
	return false
}

func (h *OpenAIGatewayHandler) allowOpenAI429Recovery(c *gin.Context, account *service.Account, err *service.UpstreamFailoverError, sameAccountCount int) bool {
	budget := openAI429RecoveryFor(c)
	budget.mu.Lock()
	if budget.configuredLimit == nil && account != nil && account.IsOpenAIOAuthLike() && err != nil && err.StatusCode == http.StatusTooManyRequests {
		limit := h.gatewayService.OpenAI429MaxRetries(c.Request.Context())
		budget.configuredLimit = &limit
	}
	budget.mu.Unlock()
	retryLimit := openAI429SameAccountRetryLimit(c, err, account)
	if budget.allow(account, err, sameAccountCount, retryLimit, time.Now()) {
		return true
	}
	route := service.RequestUpstreamRoute(c)
	requestLogger(c, "handler.openai_gateway").Warn("openai.429_recovery_exhausted",
		zap.String("upstream_transport", route.Transport), zap.String("upstream_transport_detail", route.Detail), zap.Int64("upstream_retry_after_ms", route.RetryAfterMS),
		zap.Int64("account_id", account.ID), zap.Int("max_retries", retryLimit),
		zap.Duration("recovery_window", openAI429RecoveryWindow))
	return false
}

// Use the same frozen policy for the request budget and the actual retry loop.
func openAI429SameAccountRetryLimit(c *gin.Context, err *service.UpstreamFailoverError, account *service.Account) int {
	limit := effectiveSameAccountRetryLimit(err, account)
	if account == nil || !account.IsOpenAIOAuthLike() || err == nil || err.StatusCode != http.StatusTooManyRequests {
		return limit
	}
	b := openAI429RecoveryFor(c)
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.configuredLimit == nil {
		return limit
	}
	configured := *b.configuredLimit
	if account.IsPoolMode() {
		configured = min(configured, limit)
	}
	if err.SameAccountRetryMax > 0 {
		configured = min(configured, err.SameAccountRetryMax)
	}
	return configured
}
