package service

import (
	"errors"
	"fmt"
	"strings"

	"github.com/tidwall/gjson"
)

func sanitizeOpenAIRejectedEncryptedContent(body []byte) ([]byte, bool, error) {
	var decoded map[string]any
	if err := decodeOpenAIJSONUseNumber(body, &decoded); err != nil {
		return body, false, fmt.Errorf("decode encrypted-content recovery: %w", err)
	}
	if !trimOpenAIEncryptedReasoningItems(decoded) {
		return body, false, nil
	}
	cleaned, err := marshalOpenAIUpstreamJSON(decoded)
	return cleaned, err == nil, err
}

// This is a rejected request-history error, not a measure of account health.
type openAIInvalidEncryptedContentError struct{ cause error }

func (e *openAIInvalidEncryptedContentError) Error() string { return e.cause.Error() }
func (e *openAIInvalidEncryptedContentError) Unwrap() error { return e.cause }

func openAIInvalidEncryptedContentSignal(code, message string) bool {
	if strings.EqualFold(strings.TrimSpace(code), "invalid_encrypted_content") {
		return true
	}
	message = strings.ToLower(message)
	return strings.Contains(message, "invalid_encrypted_content") ||
		(strings.Contains(message, "encrypted content") &&
			(strings.Contains(message, "hydration failed") || strings.Contains(message, "could not be verified")))
}

func isOpenAIInvalidEncryptedContentResponse(payload []byte, message string) bool {
	return openAIInvalidEncryptedContentSignal(extractUpstreamErrorCode(payload), message) ||
		openAIInvalidEncryptedContentSignal(openAIStreamFailedEventErrorCode(payload), message)
}

func isOpenAIInvalidEncryptedContentError(err error) bool {
	if err == nil {
		return false
	}
	var rejected *openAIInvalidEncryptedContentError
	return errors.As(err, &rejected) || openAIInvalidEncryptedContentSignal("", err.Error())
}

func wrapOpenAIInvalidEncryptedContentError(err error, rejected bool) error {
	if err == nil || !rejected {
		return err
	}
	return &openAIInvalidEncryptedContentError{cause: err}
}

func openAIEncryptedInputItemKind(kind, role string) string {
	kind = strings.TrimSpace(kind)
	if kind == "" {
		switch strings.TrimSpace(role) {
		case "user", "assistant", "system", "developer":
			return "message"
		}
	}
	return kind
}

// Diagnostics contain only fixed labels and counts, never prompt data or IDs.
func openAIEncryptedInputShape(body []byte) string {
	var items, messages, reasoning, compaction, references, other, top, nested, nestedOther, amsg, omitted int
	visit := func(item gjson.Result) {
		items++
		kind := item.Get("type").String()
		if kind == "" {
			omitted++
		}
		kind = openAIEncryptedInputItemKind(kind, item.Get("role").String())
		switch kind {
		case "message":
			messages++
		case "reasoning":
			reasoning++
		case "compaction", "compaction_summary":
			compaction++
		case "item_reference":
			references++
		default:
			other++
		}
		if item.Get("encrypted_content").Exists() {
			top++
		}
		if strings.HasPrefix(item.Get("id").String(), "amsg_") {
			amsg++
		}
		for _, part := range item.Get("content").Array() {
			if part.Get("type").String() == "encrypted_content" {
				nested++
				if kind != "message" && kind != "reasoning" {
					nestedOther++
				}
			}
		}
	}
	input := gjson.GetBytes(body, "input")
	if input.IsArray() {
		for _, item := range input.Array() {
			visit(item)
		}
	} else if input.IsObject() {
		visit(input)
	}
	return fmt.Sprintf("items=%d message=%d reasoning=%d compaction=%d references=%d other=%d top=%d nested=%d nested_other=%d amsg=%d omitted_type=%d previous_response=%t",
		items, messages, reasoning, compaction, references, other, top, nested, nestedOther, amsg, omitted, gjson.GetBytes(body, "previous_response_id").String() != "")
}
