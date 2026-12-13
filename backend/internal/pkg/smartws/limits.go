package smartws

import (
	"net/http"
	"strconv"
	"strings"
)

// The native WS bridge and the HTTP-to-WS adapter interpret the same
// handshake. The advertised limit applies to a single outgoing message.
const (
	MaxMessageBytesHeader          = "x-codex-websocket-max-message-bytes"
	MaxAnnouncedMessageBytes int64 = 1 << 30
	MaxResponseMessageBytes        = 16 << 20
)

// ParseMaxMessageBytes returns zero and false when no usable limit was announced.
func ParseMaxMessageBytes(h http.Header) (int64, bool) {
	n, err := strconv.ParseInt(strings.TrimSpace(h.Get(MaxMessageBytesHeader)), 10, 64)
	if err != nil || n <= 0 || n > MaxAnnouncedMessageBytes {
		return 0, false
	}
	return n, true
}

func connectionWriteLimit(resp *http.Response) int64 {
	if resp == nil {
		return maxRequestBytes
	}
	n, ok := ParseMaxMessageBytes(resp.Header)
	if !ok {
		return maxRequestBytes
	}
	return min(n, int64(maxRequestBytes))
}

// Inspect the encoded frame before consuming a reserve or moving an idle
// connection. A different matching socket may have a higher negotiated limit.
func (l *lease) fits(c *connection) bool {
	if c.writeLimit > 0 && int64(l.requestBytes) > c.writeLimit {
		l.oversized = true
		return false
	}
	return true
}
