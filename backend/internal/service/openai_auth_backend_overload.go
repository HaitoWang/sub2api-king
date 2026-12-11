package service

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/tidwall/gjson"
)

const OpenAIAuthBackendOverloadReason GatewayFailureReason = "openai_auth_backend_overloaded"
const OpenAIAuthBackendOverloadMessage = "Upstream authentication service is busy. Please retry later."
const openAIAuthBackendRetryDelay = 250 * time.Millisecond

// Only the observed authentication dependency rejection is special. Do not
// infer credential health from an arbitrary mention of 503/concurrency, and
// never override a real credential error code such as token_revoked.
func isOpenAIAuthBackendOverload(status int, payload []byte) bool {
	if status != 0 && status != http.StatusUnauthorized && status != http.StatusServiceUnavailable {
		return false
	}
	if !gjson.ValidBytes(payload) {
		return false
	}
	root := gjson.ParseBytes(payload)
	if !root.IsObject() || hasDuplicateJSONObjectKeys(root) {
		return false
	}
	envelope := root
	if response := root.Get("response"); response.Exists() {
		if !response.IsObject() || hasDuplicateJSONObjectKeys(response) || root.Get("error").Exists() {
			return false
		}
		envelope = response
	}
	e := envelope.Get("error")
	if !e.IsObject() || hasDuplicateJSONObjectKeys(e) || e.Get("type").String() != "authentication_error" {
		return false
	}
	for _, key := range []string{"code", "param"} {
		value := e.Get(key)
		if value.Exists() && value.Type != gjson.Null && (value.Type != gjson.String || strings.TrimSpace(value.Str) != "") {
			return false
		}
	}
	message := e.Get("message")
	if message.Type != gjson.String {
		return false
	}
	inner, ok := strings.CutPrefix(strings.TrimSpace(message.Str), "authentication failed (status=503):")
	if !ok || !gjson.Valid(inner) {
		return false
	}
	cause := gjson.Parse(inner)
	if !cause.IsObject() || hasDuplicateJSONObjectKeys(cause) {
		return false
	}
	return cause.Get("error").Type == gjson.String && cause.Get("error").Str == "Too many concurrent requests" && len(cause.Map()) == 1
}

func isOpenAIAuthBackendOverloadForAccount(account *Account, status int, payload []byte) bool {
	return account != nil && account.IsOpenAIOAuthLike() && isOpenAIAuthBackendOverload(status, payload)
}

func openAIAuthBackendFailure(err error) (*UpstreamFailoverError, bool) {
	var failure *UpstreamFailoverError
	ok := errors.As(err, &failure) && failure.Reason == OpenAIAuthBackendOverloadReason
	return failure, ok
}

func newOpenAIAuthBackendFailure(c *gin.Context, account *Account, status int, headers http.Header, payload []byte) *UpstreamFailoverError {
	message := extractOpenAISSEErrorMessage(payload)
	if c != nil {
		// Keep the actual upstream status in the attempt; classify the final client
		// failure as dependency unavailability rather than invalid credentials.
		appendOpsUpstreamError(c, OpsUpstreamErrorEvent{Platform: PlatformOpenAI, AccountID: account.ID,
			ProxyID: opsUpstreamProxyID(account), ProxyName: opsUpstreamProxyName(account),
			UpstreamStatusCode: status, UpstreamRequestID: headers.Get("x-request-id"),
			Kind: "request_error", Stage: string(GatewayFailureStageAccountAuth), Scope: string(GatewayFailureScopeProvider),
			Reason: string(OpenAIAuthBackendOverloadReason), Message: message})
		setOpsUpstreamError(c, http.StatusServiceUnavailable, message, "")
	}
	return &UpstreamFailoverError{StatusCode: http.StatusServiceUnavailable,
		Stage: GatewayFailureStageAccountAuth, Scope: GatewayFailureScopeProvider, Reason: OpenAIAuthBackendOverloadReason,
		NextAccountAction: NextAccountStop, RequestScopedTransient: true,
		ClientStatusCode: http.StatusServiceUnavailable, ClientMessage: OpenAIAuthBackendOverloadMessage}
}

// The caller rebuilds the same prepared request on the same account. HTTP
// rejection/failed WS handshake is replayable; dispatched WS, semantic output,
// cancellation, or the already consumed retry budget must never replay.
func retryOpenAIAuthBackendOverload(ctx context.Context, c *gin.Context, used *bool) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	clientCtx := ctx
	if c != nil && c.Request != nil {
		clientCtx = c.Request.Context()
	}
	if err := clientCtx.Err(); err != nil {
		return false, err
	}
	if *used || c == nil || c.Writer == nil || IsResponseCommitted(c) || openAIStreamClientOutputStarted(c, false) {
		return false, nil
	}
	if attempt, _ := ctx.Value(groupSmartWSAttemptKey{}).(*groupSmartWSAttempt); attempt != nil && attempt.sent.Load() {
		return false, nil
	}
	*used = true
	timer := time.NewTimer(openAIAuthBackendRetryDelay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false, ctx.Err()
	case <-clientCtx.Done():
		return false, clientCtx.Err()
	case <-timer.C:
		return true, nil
	}
}

// A different error on the second attempt keeps its classification, but cannot
// open another account retry budget after this request spent its one retry.
func stopOpenAIAuthBackendRetryFailover(err error, used bool) error {
	if !used {
		return err
	}
	var failure *UpstreamFailoverError
	if errors.As(err, &failure) {
		failure.NextAccountAction = NextAccountStop
		failure.RetryableOnSameAccount = false
	}
	return err
}
