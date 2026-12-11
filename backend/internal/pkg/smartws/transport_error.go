package smartws

import (
	"context"
	"errors"
	"io"
	"net"

	"github.com/gorilla/websocket"
)

// Preserve a small, non-sensitive classification. Close reasons and raw network
// errors may contain upstream payloads or credentials and are not propagated.
func sentTransportError(message string, cause error, beforeOutput bool) *SentError {
	err := &SentError{Err: errors.New(message), BeforeOutput: beforeOutput}
	if errors.Is(cause, context.Canceled) || errors.Is(cause, context.DeadlineExceeded) {
		return err
	}
	var closeErr *websocket.CloseError
	if errors.As(cause, &closeErr) {
		err.CloseCode = closeErr.Code
		switch closeErr.Code {
		case 1000, 1001, 1006, 1011, 1012, 1013:
			err.TransportFailure = true
		}
		return err
	}
	var netErr net.Error
	err.TransportFailure = errors.As(cause, &netErr) || errors.Is(cause, io.EOF) ||
		errors.Is(cause, io.ErrUnexpectedEOF) || errors.Is(cause, net.ErrClosed)
	return err
}
