package smartws

import (
	"context"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/gorilla/websocket"
	"github.com/tidwall/gjson"
)

// Options is populated only after authorization, account and egress selection.
// Idle controls background work. IdleReuse independently enables reusing
// completed, unbound WS connections within one authenticated scope.
type Options struct {
	GroupID, AccountID int64
	Idle               int
	IdleReuse          bool
	RequireAffinity    bool
	GeneratedSession   func(cacheKey, session, conversation string) bool
	Enabled            func(context.Context) bool
	Report             func(transport, detail string)
}

func (o Options) report(transport, detail string) {
	if o.Report != nil {
		o.Report(transport, detail)
	}
}

const (
	MaxPrewarmIdle  = 16
	warmDemandTTL   = 90 * time.Second
	warmIdleTTL     = 90 * time.Second
	spareSessionTTL = 30 * time.Second
	maxWarmDials    = 8
)

// A profile contains neither the request body nor a client context. Its key
// changes with the egress lease, credentials, URL, billing group or static headers.
type warmPlan struct {
	key, account, capability, target string
	identity                         string
	keepUntil                        time.Time
	headerBound                      bool
	headers                          http.Header
	dialer                           websocket.Dialer
	idle                             int
	claimKey                         string
	expires, retryAfter              time.Time
	enabled                          func(context.Context) bool
	// Mutable demand and inventory fields are protected by Pool.mu.
	wantShared bool
	hot        *sessionDemand
	needTLS    bool
	network    *readyTLS
}

type sessionDemand struct {
	key     string
	headers http.Header
	until   time.Time
}

type warmSlot struct {
	until   time.Time
	headers http.Header
	profile string
}

// Only a complete standalone first turn can use a connection opened without
// session headers. A continuation retains its original handshake and identity.
func freshTurn(body []byte) bool {
	v := gjson.ParseBytes(body)
	for _, k := range []string{"previous_response_id", "conversation", "resume_token", "metadata.resume_token", "client_metadata.resume_token",
		"client_metadata.previous_response_id", "client_metadata.conversation", "client_metadata.x-codex-turn-state"} {
		if field := v.Get(k); field.Exists() && field.Type != gjson.Null {
			return false
		}
	}
	if v.Get("store").Bool() {
		return false
	}
	in := v.Get("input")
	if in.Type == gjson.String {
		return true
	}
	if !in.IsArray() {
		return false
	}
	user, ok := false, true
	in.ForEach(func(_, item gjson.Result) bool {
		kind := item.Get("type").String()
		if !item.IsObject() || (kind != "" && kind != "message") || item.Get("id").Exists() {
			ok = false
			return false
		}
		switch item.Get("role").String() {
		case "developer", "system":
		case "user":
			user = true
		default:
			ok = false
			return false
		}
		return true
	})
	return ok && user
}

// The gateway sets x-codex-routing-hint from the final upstream model and
// tier. It is part of the WS profile and must be sent verbatim on upgrade.
func warmStaticHeader(name string) bool {
	switch name {
	case "authorization", "chatgpt-account-id", "openai-beta", "user-agent", "originator", "version", "x-codex-beta-features", "accept-language", "x-openai-fedramp", "x-codex-routing-hint":
		return true
	}
	return false
}

func newWarmPlan(opts Options, d *websocket.Dialer, u *url.URL, h http.Header, proxy, scope, account, capability string, body []byte) *warmPlan {
	if (opts.Idle <= 0 && !opts.IdleReuse) || opts.AccountID <= 0 || opts.GroupID <= 0 || scope == "" || h.Get("ChatGPT-Account-Id") == "" || u.RawQuery != "" || d.Jar != nil {
		return nil
	}
	// An unclaimed socket never carries a session ID, cookies, user data, turn
	// state or trace headers. If the request needs any additional handshake
	// fields, only a TCP/TLS connection may be prepared for it.
	stable := make(http.Header)
	compatible := true
	for k, values := range h {
		lower := strings.ToLower(k)
		if warmStaticHeader(lower) {
			if len(values) != 1 {
				return nil
			}
			stable[k] = append([]string(nil), values...)
			continue
		}
		switch lower {
		case "session_id", "session-id", "conversation_id", "conversation-id":
			if len(values) != 1 {
				compatible = false
			}
		default:
			compatible = false
		}
	}
	identity := digest("pristine-ws", strconv.FormatInt(opts.GroupID, 10), strconv.FormatInt(opts.AccountID, 10), u.String(), proxy, capability, stable.Get("Authorization"), stable.Get("ChatGPT-Account-Id"))
	id := digest(identity, headersKey(stable, false))
	plan := &warmPlan{
		key: id, identity: identity, account: account, capability: capability, target: u.String(), headers: stable,
		headerBound: !compatible, wantShared: compatible,
		dialer: *d, idle: min(opts.Idle, MaxPrewarmIdle), enabled: opts.Enabled,
	}
	// Metadata in the generation body is sent only after exclusive claim.
	// Handshake-bound state always requires the original upgrade headers.
	if compatible && !opts.IdleReuse && (!reliableSession(h) || freshTurn(body)) {
		plan.claimKey = id
	} else if u.Scheme == "wss" && d.NetDialTLSContext == nil {
		plan.needTLS = true
	}
	return plan
}

func (p *Pool) observeDemand(plan *warmPlan, key string, headers http.Header, reusable bool, route string) {
	if plan == nil || plan.idle <= 0 {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return
	}
	now := time.Now()
	old := p.warm[plan.account]
	if old == nil && len(p.warm) >= maxAccountStates {
		return
	}
	if plan.claimKey != "" {
		p.counters["prewarm_eligible"]++
	} else if plan.needTLS {
		p.counters["prewarm_tls_eligible"]++
		if plan.headerBound {
			p.counters["prewarm_requires_headers"]++
		} else {
			p.counters["prewarm_requires_history"]++
		}
	}
	// A secondary model should not discard a ready reserve on every change
	// of tier. Different profiles can never claim one another's WS sockets.
	if old != nil && old.key != plan.key && old.identity == plan.identity && old.wantShared && now.Before(old.keepUntil) {
		p.counters["prewarm_other_profile"]++
		return
	}
	if old != nil && old.key == plan.key {
		old.wantShared = old.wantShared || plan.wantShared
		old.needTLS = old.needTLS || (plan.needTLS && route != "reused")
		plan = old
	} else {
		if old != nil {
			plan.retryAfter = old.retryAfter
			p.dropNetworkLocked(old)
		}
		plan.keepUntil = now.Add(15 * time.Second)
		p.warm[plan.account] = plan
	}
	plan.expires = now.Add(warmDemandTTL)
	switch route {
	case "prewarmed":
		p.counters["prewarm_dispatched"]++
	case "new", "tls_prewarmed", "":
		if plan.wantShared {
			p.counters["prewarm_cold"]++
		}
	}
	// One private spare for a recently reused session. It is indexed by the
	// complete original key and can never be claimed by a different identity.
	if reusable && route == "reused" && plan.idle > 1 && canWarmSession(headers) {
		plan.hot = &sessionDemand{key: key, headers: headers.Clone(), until: now.Add(spareSessionTTL)}
	}
}

func canWarmSession(h http.Header) bool {
	for k := range h {
		lower := strings.ToLower(k)
		if warmStaticHeader(lower) {
			continue
		}
		switch lower {
		case "x-codex-installation-id", "x-codex-window-id", "session_id", "session-id", "conversation_id", "conversation-id":
		default:
			return false
		}
	}
	return true
}

// Consuming a slot irreversibly removes its pristine status, even on cancel.
func (p *Pool) consumeWarmLocked(c *connection, l *lease) {
	if c.reusable {
		p.counters["prewarm_private_claimed"]++
	} else {
		p.counters["prewarm_shared_claimed"]++
	}
	l.route = "prewarmed"
	l.warmHeaders = c.reserve.headers
	c.reserve = nil
	p.accounts[c.accountKey].spares--
	p.counters["prewarm_claimed"]++
}

func (p *Pool) spareAllowedLocked(account, capability string, now time.Time) bool {
	st := p.dials[account]
	return !p.negative[capability].After(now) && (st == nil || (st.failures == 0 && !st.httpErrorUntil.After(now) && !st.blockedUntil.After(now)))
}

func (p *Pool) claimWarmLocked(l *lease, key string, reusable bool, now time.Time) *connection {
	for c := range p.connectionsByKey[l.reserveKey] {
		if c.reserve == nil || c.active != nil || c.lastResponseID != "" || p.expired(c, now) {
			continue
		}
		if !p.spareAllowedLocked(c.accountKey, c.capabilityKey, now) || !l.fits(c) {
			continue
		}
		p.consumeWarmLocked(c, l)
		p.rekeyLocked(c, key)
		c.reusable = reusable
		c.allowIndependentReuse(l, l.warmHeaders)
		c.active = l
		p.active++
		return c
	}
	return nil
}

func (p *Pool) warmStatsLocked(out map[string]any) {
	ready := 0
	for _, st := range p.accounts {
		ready += st.spares
	}
	out["prewarm_ready"] = ready
	out["prewarm_profiles"] = len(p.warm)
	out["prewarm_connecting"] = p.warming
	out["prewarm_tls_ready"] = p.networkReady
}

// Foreground traffic has priority. Leave at least one token and concurrency
// slot available. A full account may trade only a cold, idle connection
// for a spare. Release the detached socket outside the acquisition lock.
func (p *Pool) refill(now time.Time) {
	var cold []*connection
	p.mu.Lock()
	defer func() {
		p.mu.Unlock()
		closeDetached(cold)
	}()
	if p.closed || len(p.warm) == 0 {
		return
	}
	capacity, _ := p.capacityLocked(now)
	for account, plan := range p.warm {
		st := p.accounts[account]
		if !now.Before(plan.expires) || st == nil {
			p.dropNetworkLocked(plan)
			delete(p.warm, account)
			continue
		}
		if plan.network != nil && !now.Before(plan.network.until) {
			p.dropNetworkLocked(plan)
		}
		if plan.hot != nil && !now.Before(plan.hot.until) {
			plan.hot = nil
		}
		if p.warming >= maxWarmDials || p.waiting > 0 {
			continue
		}
		have, held := st.spares, st.sockets
		if plan.network != nil {
			have++
			held++
		}
		if have >= plan.idle || len(st.waiters) > 0 || st.opening > 0 || now.Before(plan.retryAfter) || now.Before(p.negative[plan.capability]) {
			continue
		}
		dial := p.dials[account]
		if dial == nil || dial.failures > 0 || dial.inFlight > 0 || dial.httpErrorUntil.After(now) || p.config.dialConcurrent < 2 || p.config.dialBurst < 2 || dial.tokens+now.Sub(dial.refilled).Seconds()*p.config.dialRate < 2 {
			continue
		}
		work := p.nextSpareLocked(plan)
		if work == nil {
			continue
		}
		var victim *connection
		if len(p.connections)+p.opening+p.networkReady >= capacity || (p.config.adaptive && held >= p.config.perAccount) {
			for c := range p.connections {
				if c.accountKey == account && c.active == nil && c.reserve == nil && now.Sub(c.used) >= accountActivityWindow && (victim == nil || c.used.Before(victim.used)) {
					victim = c
				}
			}
			if victim == nil {
				continue
			}
		}
		if !work.network {
			work.permit, _ = p.admitDialLocked(account, now)
			if work.permit == nil {
				continue
			}
		} else {
			plan.needTLS = false
		}
		if victim != nil {
			p.detachLocked(victim)
			cold = append(cold, victim)
			p.counters["prewarm_cold_reclaimed"]++
		}
		p.opening++
		st.opening++
		p.openingKeys[work.key]++
		p.warming++
		p.warmWG.Add(1)
		go p.openSpare(plan, work)
	}
}

type spareWork struct {
	key     string
	headers http.Header
	network bool
	permit  *dialPermit
}

func (p *Pool) nextSpareLocked(plan *warmPlan) *spareWork {
	// When there is demand for both classes keep one neutral socket available.
	if plan.wantShared && len(p.connectionsByKey[plan.key]) == 0 {
		return &spareWork{key: plan.key, headers: plan.headers}
	}
	if plan.needTLS && plan.network == nil {
		return &spareWork{key: plan.key, network: true}
	}
	if hot := plan.hot; hot != nil {
		existing := p.connectionsByKey[hot.key]
		if len(existing) == 1 && p.config.perKey > 1 {
			for c := range existing {
				if c.active != nil && c.reserve == nil {
					return &spareWork{key: hot.key, headers: hot.headers}
				}
			}
		}
	}
	if plan.wantShared {
		return &spareWork{key: plan.key, headers: plan.headers}
	}
	return nil
}

func (p *Pool) openSpare(plan *warmPlan, job *spareWork) {
	defer p.warmWG.Done()
	ctx, cancel := context.WithTimeout(p.warmCtx, p.config.handshake)
	defer cancel()
	var ws *websocket.Conn
	var resp *http.Response
	var network *readyTLS
	var err error
	allowed := plan.enabled == nil || plan.enabled(ctx)
	if allowed {
		if job.network {
			network, err = prepareTLS(ctx, plan)
		} else {
			ws, resp, err = plan.dialer.DialContext(ctx, plan.target, job.headers)
		}
	}
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	now := time.Now()
	p.mu.Lock()
	p.warming--
	overLimit := p.overLimitLocked(plan.account)
	p.finishOpeningLocked(job.key, plan.account)
	outcome := "success"
	if !allowed || err != nil || (ws == nil && network == nil) {
		outcome = "connect_error"
		plan.retryAfter = now.Add(time.Minute)
		if resp != nil && resp.StatusCode >= 400 && resp.StatusCode < 500 {
			p.counters["prewarm_refused"]++
			if resp.StatusCode == http.StatusTooManyRequests {
				p.counters["prewarm_429"]++
			}
			outcome = "http_error"
			plan.retryAfter = now.Add(accountActivityWindow)
		}
		if !allowed && p.warm[plan.account] == plan {
			p.dropNetworkLocked(plan)
			delete(p.warm, plan.account)
		}
		if !allowed {
			p.counters["prewarm_disabled"]++
		} else if !p.closed {
			p.counters["prewarm_failed"]++
		}
	}
	if job.permit != nil {
		p.finishDialLocked(job.permit, outcome, now)
	}
	if outcome != "success" || overLimit || p.closed || p.warm[plan.account] != plan || !now.Before(plan.expires) || ctx.Err() != nil || !p.spareAllowedLocked(plan.account, plan.capability, now) {
		p.mu.Unlock()
		if ws != nil {
			_ = ws.Close()
		}
		if network != nil {
			network.close()
		}
		return
	}
	if network != nil {
		plan.network = network
		p.networkReady++
		p.counters["prewarm_tls_opened"]++
		p.mu.Unlock()
		return
	}
	private := job.key != plan.key
	if private && (plan.hot == nil || plan.hot.key != job.key || len(p.connectionsByKey[job.key]) != 1) {
		p.mu.Unlock()
		_ = ws.Close()
		return
	}
	ws.SetReadLimit(maxFrameBytes)
	ttl := warmIdleTTL
	if private {
		ttl = spareSessionTTL
	}
	c := &connection{pool: p, ws: ws, writeLimit: connectionWriteLimit(resp), key: job.key, accountKey: plan.account, capabilityKey: plan.capability, created: now, used: now, reusable: private,
		reserve: &warmSlot{until: now.Add(ttl), headers: handshakeResponseHeaders(resp), profile: plan.key}}
	p.attachLocked(c)
	st := p.accounts[plan.account]
	st.sockets++
	st.spares++
	p.counters["prewarm_opened"]++
	p.signalLocked()
	p.mu.Unlock()
	go c.readLoop()
}
