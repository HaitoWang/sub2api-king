package service

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"sync/atomic"

	"github.com/Wei-Shaw/sub2api/internal/pkg/logger"
	"github.com/Wei-Shaw/sub2api/internal/pkg/smartws"
	"github.com/gin-gonic/gin"
	"go.uber.org/zap"
)

var groupSmartWSHTTPFallbackStarted atomic.Uint64
var groupSmartWSHTTPFallbackCompleted atomic.Uint64
var groupSmartWSHTTPFallbackFailed atomic.Uint64

// The scanner can turn its read error into an UpstreamFailoverError. Retain the
// typed transport evidence separately, without inferring it from error text.
type groupSmartWSFailureBody struct {
	io.ReadCloser
	attempt *groupSmartWSAttempt
}

func (b *groupSmartWSFailureBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	var sent *smartws.SentError
	if errors.As(err, &sent) {
		b.attempt.transportFailure.Store(sent)
	}
	return n, err
}

// Only the Responses forwarding loops opt in. The sent marker is never cleared:
// one explicit HTTP recovery is allowed, while all other retry paths stay closed.
func prepareGroupSmartWSHTTPFallback(ctx context.Context, c *gin.Context, account *Account, err error) bool {
	attempt, _ := ctx.Value(groupSmartWSAttemptKey{}).(*groupSmartWSAttempt)
	if err == nil || attempt == nil || !attempt.httpFallbackEnabled || !attempt.sent.Load() ||
		attempt.httpFallbackUsed.Load() || attempt.request == nil || account == nil ||
		attempt.accountID != account.ID || ctx.Err() != nil ||
		attempt.clientContext == nil || attempt.clientContext.Err() != nil ||
		c == nil || c.Writer == nil || IsResponseCommitted(c) ||
		openAIStreamClientOutputStarted(c, false) {
		return false
	}
	failure := attempt.transportFailure.Load()
	if failure == nil || !failure.TransportFailure || !failure.BeforeOutput ||
		!groupSmartWSHTTPReplayable(attempt.request) {
		return false
	}
	if !attempt.httpFallbackUsed.CompareAndSwap(false, true) {
		return false
	}
	attempt.httpFallbackPending.Store(true)
	groupSmartWSHTTPFallbackStarted.Add(1)
	logger.FromContext(ctx).With(
		zap.String("component", "service.openai_gateway"),
		zap.Int64("account_id", account.ID),
		zap.Int("ws_close_code", failure.CloseCode),
	).Warn("openai.smart_ws_http_fallback_started")
	return true
}

// A request with upstream-executed tools can have effects even before a client
// sees output. Allow client-executed declarations and known read-only searches;
// tools with unknown/external effects remain non-replayable.
func groupSmartWSHTTPReplayable(req *http.Request) bool {
	if req == nil || req.GetBody == nil || req.Method != http.MethodPost {
		return false
	}
	body, err := req.GetBody()
	if err != nil {
		return false
	}
	defer func() { _ = body.Close() }()
	var payload struct {
		Stream             bool                     `json:"stream"`
		Store              bool                     `json:"store"`
		Background         bool                     `json:"background"`
		PreviousResponseID json.RawMessage          `json:"previous_response_id"`
		Conversation       json.RawMessage          `json:"conversation"`
		Tools              []groupSmartWSReplayTool `json:"tools"`
	}
	if json.NewDecoder(io.LimitReader(body, (16<<20)+1)).Decode(&payload) != nil ||
		!payload.Stream || payload.Store || payload.Background ||
		(len(payload.PreviousResponseID) > 0 && string(payload.PreviousResponseID) != "null") ||
		(len(payload.Conversation) > 0 && string(payload.Conversation) != "null") {
		return false
	}
	return groupSmartWSClientToolsOnly(payload.Tools)
}

type groupSmartWSReplayTool struct {
	Type  string                   `json:"type"`
	Tools []groupSmartWSReplayTool `json:"tools"`
}

func groupSmartWSClientToolsOnly(tools []groupSmartWSReplayTool) bool {
	for _, tool := range tools {
		switch tool.Type {
		case "function", "custom", "web_search", "web_search_preview", "file_search":
		case "namespace":
			if !groupSmartWSClientToolsOnly(tool.Tools) {
				return false
			}
		default:
			return false
		}
	}
	return true
}

func (s *OpenAIGatewayService) doGroupSmartWSHTTPFallback(next *http.Request, account *Account, attempt *groupSmartWSAttempt) (*http.Response, error) {
	if next.Body != nil {
		_ = next.Body.Close()
	}
	if account.ID != attempt.accountID || attempt.request == nil || attempt.request.GetBody == nil {
		return nil, errors.New("smart WS HTTP recovery request mismatch")
	}
	if err := attempt.clientContext.Err(); err != nil {
		return nil, err
	}
	body, err := attempt.request.GetBody()
	if err != nil {
		return nil, err
	}
	// Use the original prepared request, including model, reasoning, complete
	// input, credentials and proxy. Only its context and transport change.
	req := attempt.request.Clone(next.Context())
	req.Body = body
	ctx, cancel := context.WithCancel(req.Context())
	stop := context.AfterFunc(attempt.clientContext, cancel)
	cleanup := func() { stop(); cancel() }
	attempt.recordRoute("http", "ws_recovery")
	resp, err := s.httpUpstream.Do(req.WithContext(ctx), attempt.proxyURL, account.ID, account.Concurrency)
	if err != nil {
		_ = body.Close()
		if resp != nil && resp.Body != nil {
			_ = resp.Body.Close()
		}
		cleanup()
		return nil, err
	}
	resp.Body = &openAIRequestContextReadCloser{ReadCloser: resp.Body, cleanup: cleanup}
	return resp, nil
}

func logGroupSmartWSHTTPFallbackResult(ctx context.Context, attempt *groupSmartWSAttempt, err error) {
	if attempt == nil || !attempt.httpFallbackUsed.Load() {
		return
	}
	if err == nil {
		groupSmartWSHTTPFallbackCompleted.Add(1)
	} else {
		groupSmartWSHTTPFallbackFailed.Add(1)
	}
	logger.FromContext(ctx).With(
		zap.String("component", "service.openai_gateway"),
		zap.Int64("account_id", attempt.accountID),
		zap.Bool("completed", err == nil),
	).Info("openai.smart_ws_http_fallback_finished")
}
