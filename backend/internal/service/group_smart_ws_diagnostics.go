package service

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"strings"

	"github.com/Wei-Shaw/sub2api/internal/pkg/logger"
	"github.com/Wei-Shaw/sub2api/internal/util/logredact"
	"github.com/gin-gonic/gin"
	"github.com/tidwall/gjson"
	"go.uber.org/zap"
)

var smartWSDiagnosticSecrets = regexp.MustCompile(`(?i)bearer\s+[a-z0-9._~+/=-]+|\bsk-[a-z0-9_-]{8,}`)

func smartWSDiagnosticText(value string, limit int) string {
	value = logredact.RedactText(sanitizeUpstreamErrorMessage(value), "authorization", "api_key", "key")
	value = smartWSDiagnosticSecrets.ReplaceAllString(value, "[REDACTED]")
	return truncateString(value, limit)
}

// Keep the cause internal. Unwrapping a sent generation into a failover error
// would change replay behavior, so diagnostics never return an error value.
func logGroupSmartWSFailure(attempt *groupSmartWSAttempt, sentErr *PluginTransportError) {
	if attempt == nil || sentErr == nil || sentErr.cause == nil {
		return
	}
	ctx := attempt.clientContext
	if ctx == nil {
		ctx = context.Background()
	}
	message := smartWSDiagnosticText(sentErr.cause.Error(), 2048)
	fields := []zap.Field{
		zap.String("component", "service.openai_gateway"),
		zap.Int64("account_id", attempt.accountID),
		zap.String("cause_type", fmt.Sprintf("%T", sentErr.cause)),
		zap.String("cause_message", truncateString(message, 2048)),
		zap.Bool("request_sent", true),
		zap.Bool("http_fallback_used", attempt.httpFallbackUsed.Load()),
	}
	if failure := attempt.transportFailure.Load(); failure != nil {
		fields = append(fields, zap.Bool("transport_failure", failure.TransportFailure), zap.Bool("before_output", failure.BeforeOutput), zap.Int("ws_close_code", failure.CloseCode))
	}
	logger.FromContext(ctx).With(fields...).Warn("openai.smart_ws_attempt_failed")
}

// Always retain a small error-only envelope for SmartWS, even when full body
// logging is disabled. Never copy output, input, tools, instructions or headers.
func recordGroupSmartWSTerminalDiagnostic(ctx context.Context, c *gin.Context, payload []byte) {
	if ctx == nil || c == nil {
		return
	}
	attempt, _ := ctx.Value(groupSmartWSAttemptKey{}).(*groupSmartWSAttempt)
	if attempt == nil || !attempt.sent.Load() {
		return
	}
	diagnostic := map[string]any{"transport": "smart_ws", "message_present": false}
	for _, path := range []string{"type", "response_id", "response.id", "response.status"} {
		value := gjson.GetBytes(payload, path)
		if value.Type == gjson.String {
			diagnostic[path] = smartWSDiagnosticText(value.Str, 128)
		}
	}
	detail := map[string]string{}
	for _, field := range []string{"code", "type", "message", "param"} {
		for _, path := range []string{"response.error." + field, "error." + field} {
			value := gjson.GetBytes(payload, path)
			if value.Type != gjson.String || strings.TrimSpace(value.Str) == "" {
				continue
			}
			detail[field] = smartWSDiagnosticText(value.Str, 512)
			if field == "message" {
				diagnostic["message_present"] = true
			}
			break
		}
	}
	diagnostic["error"] = detail
	encoded, err := json.Marshal(diagnostic)
	if err == nil {
		setOpsUpstreamError(c, 0, "", string(encoded))
	}
}
