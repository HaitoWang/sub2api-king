package service

import (
	"context"
	"errors"
	"fmt"
	"github.com/gin-gonic/gin"
	"net/http"
	"sync/atomic"

	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
	"github.com/Wei-Shaw/sub2api/internal/pkg/smartws"
)

// The adapter is release-owned and has no dependency on shared plugin install state.
// It uses the same fully prepared account URL, credentials, headers and proxy as HTTP.
type groupSmartWSAttemptKey struct{}

var errSmartWSAlreadyDispatched = errors.New("smart WS request already dispatched")

type groupSmartWSAttempt struct {
	sent                atomic.Bool
	apiKeyID            int64
	httpFallbackEnabled bool
	httpFallbackUsed    atomic.Bool
	httpFallbackPending atomic.Bool
	transportFailure    atomic.Pointer[smartws.SentError]
	request             *http.Request
	proxyURL            string
	accountID           int64
	clientContext       context.Context
}

func beginGroupSmartWSAttempt(ctx context.Context, c *gin.Context) (context.Context, *groupSmartWSAttempt) {
	attempt := &groupSmartWSAttempt{apiKeyID: getAPIKeyIDFromContext(c)}
	if c != nil && c.Request != nil {
		attempt.clientContext = c.Request.Context()
	} else {
		attempt.clientContext = ctx
	}
	return context.WithValue(ctx, groupSmartWSAttemptKey{}, attempt), attempt
}
func finishGroupSmartWSAttempt(attempt *groupSmartWSAttempt, err error) error {
	if err == nil || attempt == nil || !attempt.sent.Load() {
		return err
	}
	// This provider-scoped error explicitly forbids every handler retry and
	// account switch. Preserve its 503 mapping without opening replay.
	if failure, ok := openAIAuthBackendFailure(err); ok && !failure.ShouldRetryNextAccount() && !failure.RetryableOnSameAccount {
		return err
	}
	// Core's normal early-stream failover policy must not replay a WS generation.
	sentErr := &PluginTransportError{Code: "SMART_WS_REQUEST_SENT",
		Message: "WS upstream attempt ended after dispatch; automatic replay is disabled", RequestSent: true, cause: err}
	if attempt.httpFallbackUsed.Load() {
		sentErr.Message = "WS upstream attempt failed; its single HTTP recovery did not complete"
	}
	logGroupSmartWSFailure(attempt, sentErr)
	// Preserve request-error classification without permitting WS replay.
	return wrapOpenAIInvalidEncryptedContentError(sentErr, isOpenAIInvalidEncryptedContentError(err))
}

type groupSmartWSPool interface {
	Try(*http.Request, string, string) (*http.Response, bool, error)
	Stats() map[string]any
	Close()
}

var groupSmartWSUpstreamPool groupSmartWSPool = smartws.NewPool()

func GroupSmartWSRuntimeStats() map[string]any {
	stats := groupSmartWSUpstreamPool.Stats()
	stats["http_fallback_started"] = groupSmartWSHTTPFallbackStarted.Load()
	stats["http_fallback_completed"] = groupSmartWSHTTPFallbackCompleted.Load()
	stats["http_fallback_failed"] = groupSmartWSHTTPFallbackFailed.Load()
	return stats
}

// CloseGroupSmartWSPool is called after the HTTP server has drained requests.
func CloseGroupSmartWSPool() { groupSmartWSUpstreamPool.Close() }

func groupSmartWSIdentity(ctx context.Context) (int64, string) {
	group := gatewayTokenRequestBillingGroupFromContext(ctx)
	if group == nil {
		group, _ = ctx.Value(ctxkey.Group).(*Group)
	}
	if !IsGroupContextValid(group) || group.Platform != PlatformOpenAI {
		return 0, ""
	}
	userID, _ := ctx.Value(ctxkey.UserID).(int64)
	if userID <= 0 {
		return 0, ""
	}
	attempt, _ := ctx.Value(groupSmartWSAttemptKey{}).(*groupSmartWSAttempt)
	if attempt == nil || attempt.apiKeyID <= 0 {
		return 0, ""
	}
	return group.ID, fmt.Sprintf("group:%d/user:%d/key:%d", group.ID, userID, attempt.apiKeyID)
}

func (s *OpenAIGatewayService) tryGroupSmartWS(request *http.Request, proxyURL string, account *Account) (*http.Response, bool, error) {
	if s == nil || s.settingService == nil || request == nil || account == nil ||
		account.Platform != PlatformOpenAI || account.Type != AccountTypeOAuth ||
		account.IsOpenAIWSForceHTTPEnabled() ||
		!account.IsOpenAIResponsesWebSocketV2Enabled() {
		return nil, false, nil
	}
	if s.cfg == nil || !s.cfg.Gateway.OpenAIWS.Enabled || !s.cfg.Gateway.OpenAIWS.OAuthEnabled || s.cfg.Gateway.OpenAIWS.ForceHTTP {
		return nil, false, nil
	}
	groupID, scope := groupSmartWSIdentity(request.Context())
	if groupID <= 0 || !s.settingService.GroupSmartWSEnabled(request.Context(), groupID) {
		return nil, false, nil
	}
	resp, handled, err := groupSmartWSUpstreamPool.Try(request, proxyURL, scope)
	attempt, _ := request.Context().Value(groupSmartWSAttemptKey{}).(*groupSmartWSAttempt)
	var sent *smartws.SentError
	if attempt != nil && ((resp != nil && resp.Header.Get("X-Sub2-Upstream-Transport") == "websocket") || errors.As(err, &sent)) {
		attempt.sent.Store(true)
		attempt.request = request.Clone(request.Context())
		attempt.proxyURL = proxyURL
		attempt.accountID = account.ID
		if resp != nil && resp.Body != nil {
			resp.Body = &groupSmartWSFailureBody{ReadCloser: resp.Body, attempt: attempt}
		}
		if sent != nil {
			attempt.transportFailure.Store(sent)
		}
	}
	if errors.As(err, &sent) {
		return resp, true, &PluginTransportError{
			Code:        "SMART_WS_DISPATCH_UNCERTAIN",
			Message:     "WS upstream request may have been sent; automatic replay is disabled",
			RequestSent: true,
			cause:       sent,
		}
	}
	return resp, handled, err
}
