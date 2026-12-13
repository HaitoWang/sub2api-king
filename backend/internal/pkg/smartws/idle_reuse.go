package smartws

import (
	"net/http"
	"strings"
	"time"

	"github.com/tidwall/gjson"
)

// A reusable transport is created without a session binding from the start.
// A socket upgraded with real session headers never enters this index. The
// caller must prove that any omitted ID is derived from a cache key which is
// still present in the complete generation frame. The original HTTP request,
// including its headers, remains intact for pre-dispatch fallback.
func (p *Pool) prepareIdleLease(l *lease, plan *warmPlan, opts Options, scope string, h http.Header, body []byte) {
	if !opts.IdleReuse || plan == nil {
		return
	}
	// A session-bearing request that cannot be proven independent must use
	// its own upgrade. Private spares are still found by full affinity.
	l.reserveKey = ""
	plan.claimKey = ""
	plan.wantShared = false
	plan.needTLS = strings.HasPrefix(plan.target, "wss://") && plan.dialer.NetDialTLSContext == nil
	if opts.RequireAffinity || plan.headerBound || strings.TrimSpace(scope) == "" {
		p.count("idle_reuse_bound_headers")
		return
	}
	v := gjson.ParseBytes(body).Map()
	if reliableSession(h) {
		cache := v["prompt_cache_key"]
		if cache.Type != gjson.String || strings.TrimSpace(cache.Str) == "" || opts.GeneratedSession == nil ||
			!opts.GeneratedSession(cache.Str, h.Get("Session_id"), h.Get("Conversation_id")) ||
			h.Get("Session-Id") != "" || h.Get("Conversation-Id") != "" {
			p.count("idle_reuse_bound_session")
			return
		}
	}
	if !independentInput(v) {
		p.count("idle_reuse_bound_input")
		switch {
		case v["store"].Type != gjson.False:
			p.count("idle_reuse_requires_storage")
		case !staticClientMetadata(v["client_metadata"]):
			p.count("idle_reuse_client_state")
		case v["context_management"].Exists():
			p.count("idle_reuse_context_management")
		default:
			p.count("idle_reuse_history_or_state")
		}
		return
	}
	// Only a digest is retained. The WS profile includes group, local
	// account, upstream credentials, destination, proxy and static headers.
	l.idleKey = digest("independent", scope, plan.key, v["model"].String(), v["service_tier"].Raw,
		v["client_metadata"].Raw, v["user"].Raw, v["safety_identifier"].Raw)
	if plan.idle > 0 {
		l.reserveKey = plan.key
	}
	plan.needTLS = false
	plan.wantShared = true
	plan.claimKey = plan.key
	p.count("idle_reuse_eligible")
}

// The OAuth builder adds a stable device identifier even for an
// independent first request. Its exact representation is part of idleKey.
// No other client metadata is allowed across independent turns.
func staticClientMetadata(field gjson.Result) bool {
	if !field.Exists() || field.Type == gjson.Null {
		return true
	}
	if !field.IsObject() {
		return false
	}
	fields := field.Map()
	if len(fields) == 0 {
		return true
	}
	id, ok := fields["x-codex-installation-id"]
	return len(fields) == 1 && ok && id.Type == gjson.String && strings.TrimSpace(id.Str) != ""
}

// Do not infer independence solely from the absence of previous_response_id.
// Server-side references and tool results without their call are not a
// complete transcript. Unknown extensions stay on the exact-affinity path.
func independentInput(v map[string]gjson.Result) bool {
	if !v["store"].Exists() || v["store"].Type != gjson.False || v["model"].Type != gjson.String || v["model"].Str == "" {
		return false
	}
	if !staticClientMetadata(v["client_metadata"]) {
		return false
	}
	for _, k := range []string{"previous_response_id", "conversation", "conversation_id", "session_id", "session", "thread_id", "resume_token", "response_id", "turn_state", "x-codex-turn-state", "metadata", "context_management"} {
		f := v[k]
		if !f.Exists() || f.Type == gjson.Null {
			continue
		}
		if k == "metadata" && f.IsObject() && len(f.Map()) == 0 {
			continue
		}
		return false
	}
	in := v["input"]
	if in.Type == gjson.String {
		return in.Str != ""
	}
	if !in.IsArray() {
		return false
	}
	var calls map[string]bool
	valid, user := true, false
	in.ForEach(func(_, item gjson.Result) bool {
		if !item.IsObject() || item.Get("id").Exists() || item.Get("response_id").Exists() || item.Get("encrypted_content").Exists() {
			valid = false
			return false
		}
		switch item.Get("type").String() {
		case "", "message":
			switch item.Get("role").String() {
			case "developer", "system", "assistant":
			case "user":
				user = true
			default:
				valid = false
			}
			content := item.Get("content")
			if content.IsArray() {
				content.ForEach(func(_, part gjson.Result) bool {
					switch part.Get("type").String() {
					case "input_text", "output_text", "input_image", "input_file", "refusal":
					default:
						valid = false
					}
					return valid
				})
			} else if content.Type != gjson.String {
				valid = false
			}
		case "function_call":
			id := item.Get("call_id").String()
			if id == "" || calls[id] || !item.Get("arguments").Exists() || item.Get("name").String() == "" {
				valid = false
				return false
			}
			if calls == nil {
				calls = make(map[string]bool)
			}
			calls[id] = true
		case "function_call_output":
			id := item.Get("call_id").String()
			if !calls[id] || !item.Get("output").Exists() {
				valid = false
				return false
			}
			delete(calls, id)
		default:
			valid = false
		}
		return valid
	})
	return valid && user && len(calls) == 0
}

// Read state fields only on control and lifecycle events. A model may
// legitimately mention header names in its own generated text.
func bindsIndependentSocket(kind string, data []byte) bool {
	if !isControlEvent(kind) && kind != "response.created" && kind != "response.metadata" && kind != "response.completed" && kind != "response.done" && kind != "response.in_progress" {
		return false
	}
	fields := gjson.ParseBytes(data).Map()
	if hasBoundFields(fields, kind == "codex.response.metadata") {
		return true
	}
	if response := fields["response"]; response.IsObject() {
		return hasBoundFields(response.Map(), false)
	}
	return false
}

func hasBoundFields(fields map[string]gjson.Result, turnEnvelope bool) bool {
	if v := fields["store"]; v.Exists() && v.Type != gjson.Null && v.Type != gjson.False {
		return true
	}
	for _, name := range []string{"previous_response_id", "conversation", "conversation_id", "session_id", "thread_id", "resume_token", "turn_state", "x-codex-turn-state"} {
		if value := fields[name]; value.Exists() && value.Type != gjson.Null {
			return true
		}
	}
	for _, name := range []string{"headers", "metadata", "client_metadata"} {
		if v := fields[name]; v.IsObject() {
			bound := false
			v.ForEach(func(k, value gjson.Result) bool {
				switch strings.ToLower(k.Str) {
				case "x-codex-turn-state":
					// Codex sends this response header for each turn, including
					// independent requests. It is delivered only to that lease.
					// Neither incoming state nor handshake state is transferable.
					bound = value.Type != gjson.Null && (!turnEnvelope || name != "headers" || value.Type != gjson.String)
				case "x-codex-turn-metadata", "turn_state", "session_id", "conversation_id", "thread_id", "resume_token", "previous_response_id", "conversation":
					bound = value.Type != gjson.Null
				}
				return !bound
			})
			if bound {
				return true
			}
		}
	}
	return false
}

// Only an ordinary dial with neutral headers or an unused neutral reserve
// may call this function. Session-bound responses stay out of circulation.
func (c *connection) allowIndependentReuse(l *lease, response http.Header) {
	if l.idleKey == "" {
		return
	}
	if response.Get("X-Codex-Turn-State") != "" {
		c.exactOnly = true
		c.idleKey = l.idleKey
		return
	}
	c.idleKey = l.idleKey
	c.reusable = true
}

func (p *Pool) addIdleLocked(c *connection) {
	if c.exactOnly || c.idleKey == "" || c.lastResponseID == "" || c.active != nil || c.reserve != nil {
		return
	}
	m := p.independent[c.idleKey]
	if m == nil {
		m = make(map[*connection]struct{})
		p.independent[c.idleKey] = m
	}
	m[c] = struct{}{}
}

func (p *Pool) removeIdleLocked(c *connection) {
	if c.idleKey == "" {
		return
	}
	m := p.independent[c.idleKey]
	delete(m, c)
	if len(m) == 0 {
		delete(p.independent, c.idleKey)
	}
}

// Pick the least recently used compatible socket, preserving hotter exact
// matches. No ownership change takes place outside the acquisition lock.
func (p *Pool) compatibleIdleLocked(l *lease, key, account, capability string, keyCount int, now time.Time) *connection {
	if l.idleKey == "" || !p.spareAllowedLocked(account, capability, now) {
		return nil
	}
	var found *connection
	for c := range p.independent[l.idleKey] {
		if c.active != nil || !c.reusable || c.exactOnly || c.reserve != nil || c.accountKey != account || c.capabilityKey != capability || p.expired(c, now) {
			continue
		}
		if c.key != key && (keyCount >= p.config.perKey || !p.reuseTurnLocked(p.accounts[account], nil, c.key)) {
			continue
		}
		if l.fits(c) && (found == nil || c.used.Before(found.used)) {
			found = c
		}
	}
	if found != nil && found.key != key {
		p.rekeyLocked(found, key)
	}
	return found
}

// Moving the affinity index must not change the physical socket count.
func (p *Pool) rekeyLocked(c *connection, key string) {
	delete(p.connectionsByKey[c.key], c)
	if len(p.connectionsByKey[c.key]) == 0 {
		delete(p.connectionsByKey, c.key)
	}
	c.key = key
	p.attachLocked(c)
}
