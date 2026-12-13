package service

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"

	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
	"github.com/Wei-Shaw/sub2api/internal/pkg/smartws"
	"github.com/gin-gonic/gin"
	"github.com/tidwall/gjson"
)

// The adapter is release-owned and has no dependency on shared plugin install state.
// It uses the same fully prepared account URL, credentials, headers and proxy as HTTP.
type groupSmartWSAttemptKey struct{}

var errSmartWSAlreadyDispatched = errors.New("smart WS request already dispatched")

type smartWSTurnHeaderSource interface {
	SmartWSTurnHeaders() http.Header
}

// Read only the response-local snapshot of the active WS attempt. In
// particular an HTTP recovery must use its own response headers. The scanner
// owns the source, the handler goroutine alone updates the HTTP projection.
func mergeSmartWSTurnHeaders(ctx context.Context, resp *http.Response, result *OpenAIForwardResult) bool {
	if ctx == nil || resp == nil {
		return false
	}
	a, _ := ctx.Value(groupSmartWSAttemptKey{}).(*groupSmartWSAttempt)
	if a == nil || a.transport != "ws" || a.turnHeaders == nil || a.wsResponse != resp {
		return false
	}
	fields := a.turnHeaders.SmartWSTurnHeaders()
	if len(fields) == 0 {
		return false
	}
	if resp.Header == nil {
		resp.Header = make(http.Header)
	}
	for name, values := range fields {
		resp.Header[name] = values
	}
	if result != nil {
		if id := fields.Get("x-request-id"); id != "" {
			result.RequestID = id
		}
		result.UpstreamHeaders = resp.Header
	}
	return true
}

type groupSmartWSAttempt struct {
	wsResponse          *http.Response
	turnHeaders         smartWSTurnHeaderSource
	transport, detail   string
	ginContext          *gin.Context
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
	attempt := &groupSmartWSAttempt{apiKeyID: getAPIKeyIDFromContext(c), ginContext: c}
	attempt.publishRoute(0, nil)
	if c != nil && c.Request != nil {
		attempt.clientContext = c.Request.Context()
	} else {
		attempt.clientContext = ctx
	}
	return context.WithValue(ctx, groupSmartWSAttemptKey{}, attempt), attempt
}

func (a *groupSmartWSAttempt) annotate(result *OpenAIForwardResult) {
	if result == nil || a == nil || (a.transport == "" && a.detail == "") {
		return
	}
	result.UpstreamTransport, result.UpstreamTransportDetail = a.transport, a.detail
}

func (a *groupSmartWSAttempt) recordRoute(transport, detail string) {
	if a != nil {
		a.transport, a.detail = transport, detail
	}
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
	SetCapacityLimits(perAccount, total int)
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
	attempt, _ := request.Context().Value(groupSmartWSAttemptKey{}).(*groupSmartWSAttempt)
	var resp *http.Response
	var handled bool
	var err error
	if pool, ok := groupSmartWSUpstreamPool.(interface {
		TryWithOptions(*http.Request, string, string, smartws.Options) (*http.Response, bool, error)
	}); ok {
		settings, snapshots, accountID := s.settingService, s.schedulerSnapshot, account.ID
		// Recheck availability immediately before background I/O. Only
		// retain the selected route, never the client request or gin context.
		enabled := func(ctx context.Context) bool {
			if !settings.GroupSmartWSEnabled(ctx, groupID) {
				return false
			}
			if snapshots == nil {
				return true
			}
			fresh, fetchErr := snapshots.GetAccount(ctx, accountID)
			if fetchErr != nil || fresh == nil || !fresh.IsSchedulable() || fresh.IsOpenAIWSForceHTTPEnabled() || !fresh.IsOpenAIResponsesWebSocketV2Enabled() {
				return false
			}
			currentProxy, proxyErr := resolveOpenAIAccountProxyURL(ctx, fresh, nil)
			return proxyErr == nil && currentProxy == proxyURL
		}
		opts := smartws.Options{
			IdleReuse: s.cfg.Gateway.OpenAIWS.SmartWSIdleReuse,
			AccountID: account.ID, GroupID: groupID, Idle: s.cfg.Gateway.OpenAIWS.SmartWSPrewarmIdle,
			Enabled: enabled,
			Report:  attempt.recordRoute,
		}
		configureSmartWSIdleReuse(&opts, attempt, account, request)
		resp, handled, err = pool.TryWithOptions(request, proxyURL, scope, opts)
	} else {
		resp, handled, err = groupSmartWSUpstreamPool.Try(request, proxyURL, scope)
	}
	var sent *smartws.SentError
	if attempt != nil && ((resp != nil && resp.Header.Get("X-Sub2-Upstream-Transport") == "websocket") || errors.As(err, &sent)) {
		if attempt.transport != "ws" {
			attempt.recordRoute("ws", "new")
		}
		attempt.sent.Store(true)
		attempt.request = request.Clone(request.Context())
		attempt.proxyURL = proxyURL
		attempt.accountID = account.ID
		if resp != nil && resp.Body != nil {
			attempt.wsResponse = resp
			attempt.turnHeaders, _ = resp.Body.(smartWSTurnHeaderSource)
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

type smartWSGeneratedAffinityKey struct{}

type smartWSGeneratedAffinity struct {
	accountID, keyID             int64
	cache, session, conversation string
}

// The body cache key and the generated session use different namespaces.
// Capture the gateway-created pair at the builder and revalidate it after
// all transformations. Client headers never grant permission to omit IDs.
func markGeneratedSmartWSAffinity(r *http.Request, accountID int64, body []byte) *http.Request {
	a, _ := r.Context().Value(groupSmartWSAttemptKey{}).(*groupSmartWSAttempt)
	if a == nil || a.apiKeyID <= 0 {
		return r
	}
	cache := gjson.GetBytes(body, "prompt_cache_key")
	if cache.Type != gjson.String || cache.Str == "" || r.Header.Get("Session_id") == "" {
		return r
	}
	trusted := smartWSGeneratedAffinity{accountID: accountID, keyID: a.apiKeyID, cache: cache.Str, session: r.Header.Get("Session_id"), conversation: r.Header.Get("Conversation_id")}
	return r.WithContext(context.WithValue(r.Context(), smartWSGeneratedAffinityKey{}, trusted))
}

func configureSmartWSIdleReuse(opts *smartws.Options, a *groupSmartWSAttempt, account *Account, r *http.Request) {
	if !opts.IdleReuse {
		return
	}
	opts.RequireAffinity = true
	if a == nil || a.ginContext == nil || a.ginContext.Request == nil || a.apiKeyID <= 0 || account == nil || r == nil {
		return
	}
	c := a.ginContext
	for name := range c.Request.Header {
		switch strings.ToLower(name) {
		case "session_id", "session-id", "x-session-id", "conversation_id", "conversation-id", "x-conversation-id", "x-codex-turn-state", "x-codex-turn-metadata", "x-codex-window-id", "x-codex-installation-id", "thread-id", "x-client-request-id":
			return
		}
	}
	if stagedCodexFingerprintIDs(c, account) != nil || c.Request.Header.Get("Upgrade") != "" || isOpenAIResponsesCompactPath(c) {
		return
	}
	opts.RequireAffinity = false
	trusted, ok := r.Context().Value(smartWSGeneratedAffinityKey{}).(smartWSGeneratedAffinity)
	if !ok || trusted.accountID != account.ID || trusted.keyID != a.apiKeyID {
		return
	}
	opts.GeneratedSession = func(cacheKey, session, conversation string) bool {
		return cacheKey == trusted.cache && session == trusted.session && conversation == trusted.conversation
	}
}
