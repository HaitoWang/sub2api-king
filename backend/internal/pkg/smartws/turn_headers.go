package smartws

import (
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/tidwall/gjson"
	"golang.org/x/net/http/httpguts"
)

// Only the current response owns these values. A connection can already be
// serving a later turn by the time the first handler finishes accounting.
type turnHeaders struct {
	fields http.Header
	resets [2]int64 // Unix seconds, so long generations don't extend a quota window.
}

var quotaPrefixes = [...]string{"x-codex-primary-", "x-codex-secondary-"}

// SmartWSTurnHeaders returns a detached snapshot. The upstream scanner can be
// running on another goroutine and must never write the HTTP handler's headers.
func (b *eventBody) SmartWSTurnHeaders() http.Header {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.metadata.snapshot(time.Now().Unix())
}

func (m *turnHeaders) snapshot(now int64) http.Header {
	out := m.fields.Clone()
	for i, reset := range m.resets {
		if reset > 0 {
			if out == nil {
				out = make(http.Header)
			}
			out.Set(quotaPrefixes[i]+"reset-after-seconds", strconv.FormatInt(max(0, reset-now), 10))
		}
	}
	return out
}

func (m *turnHeaders) set(key, value string) {
	if m.fields == nil {
		m.fields = make(http.Header)
	}
	m.fields.Set(key, strings.Clone(value))
}

func isAccountQuota(v gjson.Result) bool {
	for _, key := range []string{"limit_id", "limit_name", "metered_limit_name"} {
		name := v.Get(key)
		if !name.Exists() || name.Type == gjson.Null {
			continue
		}
		if name.Type != gjson.String {
			return false
		}
		if s := strings.TrimSpace(name.Str); s != "" && !strings.EqualFold(s, "codex") {
			return false
		}
	}
	return true
}

func headerValue(v gjson.Result) string {
	if v.IsArray() {
		v = v.Get("0")
	}
	switch v.Type {
	case gjson.String:
		return v.Str
	case gjson.Number:
		return v.Raw
	default:
		return ""
	}
}

func (m *turnHeaders) percent(key, v string) {
	if len(v) > 32 || v == "" {
		return
	}
	n, err := strconv.ParseFloat(v, 64)
	if err == nil && !math.IsNaN(n) && n >= 0 && n <= 100 {
		m.set(key, strconv.FormatFloat(n, 'f', -1, 64))
	}
}

func (m *turnHeaders) window(i int, field, value string, now int64) {
	if value == "" || len(value) > 32 {
		return
	}
	prefix := quotaPrefixes[i]
	if field == "used-percent" {
		m.percent(prefix+field, value)
		return
	}
	n, err := strconv.ParseInt(value, 10, 64)
	if err != nil || n < 0 {
		return
	}
	switch field {
	case "window-minutes":
		if n > 0 && n <= math.MaxInt32 {
			m.set(prefix+field, strconv.FormatInt(n, 10))
		}
	case "reset-at":
		if n > 0 && n <= now+math.MaxInt32 {
			m.resets[i] = n
		}
	case "reset-after-seconds":
		if n <= math.MaxInt32 {
			m.resets[i] = now + n
		}
	}
}

// observe runs only on validated control frames. Named feature buckets must
// never update the account-wide windows. OAuth headers and arbitrary upstream
// metadata are not part of the projection.
func (m *turnHeaders) observe(kind string, payload []byte, now int64) {
	frame := gjson.ParseBytes(payload)
	accountQuota := isAccountQuota(frame)
	if kind == "codex.rate_limits" {
		limits := frame.Get("rate_limits")
		if !accountQuota || !limits.IsObject() || !isAccountQuota(limits) {
			return
		}
		for i, key := range []string{"primary", "secondary"} {
			w := limits.Get(key)
			if !w.IsObject() || !isAccountQuota(w) {
				continue
			}
			m.window(i, "used-percent", headerValue(w.Get("used_percent")), now)
			m.window(i, "window-minutes", headerValue(w.Get("window_minutes")), now)
			for _, k := range []string{"resets_in_seconds", "reset_after_seconds"} {
				m.window(i, "reset-after-seconds", headerValue(w.Get(k)), now)
			}
			for _, k := range []string{"resets_at", "reset_at"} {
				m.window(i, "reset-at", headerValue(w.Get(k)), now)
			}
		}
		return
	}
	if kind != "codex.response.metadata" && kind != "response.metadata" {
		return
	}
	h := frame.Get("headers")
	if !h.IsObject() {
		return
	}
	var absolute [2]string
	h.ForEach(func(k, v gjson.Result) bool {
		name := strings.ToLower(k.Str)
		value := headerValue(v)
		switch name {
		case "x-request-id", "x-codex-turn-state":
			limit := 256
			if name == "x-codex-turn-state" {
				limit = 8192
			}
			if value != "" && len(value) <= limit && httpguts.ValidHeaderFieldValue(value) && strings.TrimSpace(value) == value && !strings.Contains(value, "\t") {
				m.set(name, value)
			}
		case "x-codex-primary-over-secondary-limit-percent":
			if accountQuota {
				m.percent(name, value)
			}
		default:
			if !accountQuota {
				return true
			}
			for i, prefix := range quotaPrefixes {
				if field, ok := strings.CutPrefix(name, prefix); ok {
					if field == "reset-at" {
						absolute[i] = value
					} else {
						m.window(i, field, value, now)
					}
				}
			}
		}
		return true
	})
	for i, v := range absolute {
		m.window(i, "reset-at", v, now)
	}
}
