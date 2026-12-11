package service

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"

	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
)

const (
	FastDegradeCheckExtraKey      = "fast_degrade_check"
	FastDegradeProbeModel         = "gpt-6.2-astra"
	FastDegradeStatusNormal       = "normal"
	FastDegradeStatusDegraded     = "degraded"
	FastDegradeStatusInconclusive = "inconclusive"

	fastDegradeMethodHTTP = "oauth_minimal"
	fastDegradeMethodWS   = "oauth_minimal_ws"
	chatgptCodexWSURL     = "wss://chatgpt.com/backend-api/codex/responses"

	fastDegradeTickInterval       = 15 * time.Second
	fastDegradeProbeTimeout       = 25 * time.Second
	fastDegradeHTTPAttemptTimeout = 8 * time.Second
	fastDegradeWSAttemptTimeout   = 8 * time.Second
	fastDegradeWSRetryDelay       = 400 * time.Millisecond
	fastDegradeWSMaxReadFrames    = 8
	fastDegradeDefaultWorkers     = 8
	fastDegradeMaxResponseBytes   = 16 * 1024
	fastDegradeMaxItemPreview     = 50
)

var (
	ErrGroupDegradeCheckDisabled = infraerrors.BadRequest("GROUP_DEGRADE_CHECK_DISABLED", "请先启用该分组的快速降智检测并保存后再手动检测")
	ErrGroupDegradeCheckRunning  = infraerrors.New(409, "GROUP_DEGRADE_CHECK_RUNNING", "该分组正在执行降智检测，请稍后再试")
	ErrFastDegradeResultStale    = errors.New("degradation result superseded by account or policy changes")

	fastDegradeSupportedValuesRe = regexp.MustCompile(`(?i)supported values are:\s*(.+)$`)
	fastDegradeSingleQuotedRe    = regexp.MustCompile(`'([a-zA-Z0-9._-]+)'`)
	fastDegradeBacktickModelRe   = regexp.MustCompile("`([^`]+)`")
	fastDegradeDateSuffixRe      = regexp.MustCompile(`^\d{4}-\d{2}-\d{2}$`)
)

// FastDegradeCheckGuard prevents a delayed probe from undoing an administrator's
// policy change, manual resume, group removal, or a more recent probe result.
type FastDegradeCheckGuard struct {
	Policy    GroupDegradeCheckPolicy
	Epoch     string
	StartedAt string
}

// FastDegradeCheckAccountWriter persists the degrade marker (and optional pause) atomically.
type FastDegradeCheckAccountWriter interface {
	ApplyFastDegradeCheckResult(
		ctx context.Context,
		accountID int64,
		groupID int64,
		degraded bool,
		autoPause bool,
		payload map[string]any,
		guard FastDegradeCheckGuard,
	) (pausedNow bool, err error)
}

// GroupDegradeCheckDegradedItem summarizes one degraded account found during a group run.
type GroupDegradeCheckDegradedItem struct {
	AccountID   int64  `json:"account_id"`
	AccountName string `json:"account_name"`
	Reason      string `json:"reason"`
	Message     string `json:"message"`
	Paused      bool   `json:"paused"`
}

// GroupDegradeCheckRunSummary is returned for manual runs and retained in runtime status.
type GroupDegradeCheckRunSummary struct {
	GroupID          int64                           `json:"group_id"`
	Trigger          string                          `json:"trigger"`
	StartedAt        string                          `json:"started_at"`
	FinishedAt       string                          `json:"finished_at"`
	DurationMs       int64                           `json:"duration_ms"`
	Total            int                             `json:"total"`
	Normal           int                             `json:"normal"`
	Degraded         int                             `json:"degraded"`
	Paused           int                             `json:"paused"`
	Inconclusive     int                             `json:"inconclusive"`
	WSFallbacks      int                             `json:"ws_fallbacks,omitempty"`
	AutoPause        bool                            `json:"auto_pause"`
	IncludePaused    bool                            `json:"include_paused"`
	DegradedAccounts []GroupDegradeCheckDegradedItem `json:"degraded_accounts"`
}

// GroupDegradeCheckRuntimeStatus describes live scheduler state for one group.
type GroupDegradeCheckRuntimeStatus struct {
	Running   bool                         `json:"running"`
	NextRunAt string                       `json:"next_run_at,omitempty"`
	LastRun   *GroupDegradeCheckRunSummary `json:"last_run,omitempty"`
	LastError string                       `json:"last_error,omitempty"`
}

// GroupDegradeInterceptionStats counts distinct accounts successfully auto-paused by one group.
type GroupDegradeInterceptionStats struct {
	TotalAccounts int64 `json:"total_accounts"`
	TodayAccounts int64 `json:"today_accounts"`
}

type groupDegradeInterceptionReader interface {
	GroupDegradeInterceptionStats(context.Context, int64) (*GroupDegradeInterceptionStats, error)
}

// GroupDegradeCheckState bundles policy and runtime status for admin API responses.
type GroupDegradeCheckState struct {
	Policy            GroupDegradeCheckPolicy        `json:"policy"`
	Status            GroupDegradeCheckRuntimeStatus `json:"status"`
	InterceptionStats *GroupDegradeInterceptionStats `json:"interception_stats,omitempty"`
}

type groupDegradeScheduleEntry struct {
	running         bool
	intervalMinutes int
	revision        int64
	nextRunAt       time.Time
	lastRun         *GroupDegradeCheckRunSummary
	lastError       string
}

type fastDegradeProbeOutcome struct {
	verdict string
	reason  string
	message string
	method  string
	usedWS  bool
}

// GroupDegradeCheckService runs generic (non-BPS) 0-quota OpenAI OAuth fast degradation probes per group.
type GroupDegradeCheckService struct {
	groupRepo           GroupRepository
	accountRepo         AccountRepository
	proxyRepo           ProxyRepository
	settingService      *SettingService
	tokenProvider       *OpenAITokenProvider
	httpUpstream        HTTPUpstream
	tlsFPProfileService *TLSFingerprintProfileService
	runtimeBlocker      AccountRuntimeBlocker
	wsDialer            openAIWSClientDialer
	leaderLockCache     LeaderLockCache
	probeSlots          chan struct{}

	// Optional hooks for unit tests to substitute HTTP/WS endpoints or probing without live network I/O.
	probeFunc    func(ctx context.Context, account *Account) fastDegradeProbeOutcome
	nowFunc      func() time.Time
	wsProbeURL   string
	wsRetryDelay time.Duration

	mu        sync.Mutex
	schedules map[int64]*groupDegradeScheduleEntry

	stopCh   chan struct{}
	stopOnce sync.Once
	wg       sync.WaitGroup
}

func NewGroupDegradeCheckService(
	groupRepo GroupRepository,
	accountRepo AccountRepository,
	proxyRepo ProxyRepository,
	settingService *SettingService,
	tokenProvider *OpenAITokenProvider,
	httpUpstream HTTPUpstream,
	tlsFPProfileService *TLSFingerprintProfileService,
	runtimeBlocker AccountRuntimeBlocker,
) *GroupDegradeCheckService {
	return &GroupDegradeCheckService{
		groupRepo:           groupRepo,
		accountRepo:         accountRepo,
		proxyRepo:           proxyRepo,
		settingService:      settingService,
		tokenProvider:       tokenProvider,
		httpUpstream:        httpUpstream,
		tlsFPProfileService: tlsFPProfileService,
		runtimeBlocker:      runtimeBlocker,
		wsDialer:            newDefaultOpenAIWSClientDialer(),
		probeSlots:          make(chan struct{}, fastDegradeDefaultWorkers),
		nowFunc:             time.Now,
		wsProbeURL:          chatgptCodexWSURL,
		wsRetryDelay:        fastDegradeWSRetryDelay,
		schedules:           make(map[int64]*groupDegradeScheduleEntry),
		stopCh:              make(chan struct{}),
	}
}

func (s *GroupDegradeCheckService) now() time.Time {
	if s != nil && s.nowFunc != nil {
		return s.nowFunc()
	}
	return time.Now()
}

// Start launches the background periodic scanner for OpenAI groups with degrade detection enabled.
func (s *GroupDegradeCheckService) Start() {
	if s == nil || s.groupRepo == nil || s.accountRepo == nil || s.settingService == nil {
		return
	}
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		ticker := time.NewTicker(fastDegradeTickInterval)
		defer ticker.Stop()

		for {
			select {
			case <-ticker.C:
				s.tick()
			case <-s.stopCh:
				return
			}
		}
	}()
}

// Stop gracefully shuts down background scheduled checks.
func (s *GroupDegradeCheckService) Stop() {
	if s == nil {
		return
	}
	s.stopOnce.Do(func() {
		close(s.stopCh)
	})
	s.wg.Wait()
}

// OnPolicyUpdated refreshes the in-memory next run schedule immediately after an admin saves settings.
func (s *GroupDegradeCheckService) OnPolicyUpdated(groupID int64, policy GroupDegradeCheckPolicy) {
	if s == nil || groupID <= 0 {
		return
	}
	now := s.now()
	s.mu.Lock()
	defer s.mu.Unlock()
	entry := s.ensureEntryLocked(groupID)
	entry.intervalMinutes = policy.IntervalMinutes
	entry.revision = policy.Revision
	if policy.Enabled && policy.IntervalMinutes > 0 {
		entry.nextRunAt = now.Add(time.Duration(policy.IntervalMinutes) * time.Minute)
	} else {
		entry.nextRunAt = time.Time{}
	}
}

// GetInterceptionStats returns nil if history could not be read. Policy and runtime state
// remain usable; callers must not present a database failure as zero successful pauses.
func (s *GroupDegradeCheckService) GetInterceptionStats(ctx context.Context, groupID int64) *GroupDegradeInterceptionStats {
	if s == nil || groupID <= 0 {
		return nil
	}
	reader, ok := s.accountRepo.(groupDegradeInterceptionReader)
	if !ok {
		return nil
	}
	stats, err := reader.GroupDegradeInterceptionStats(ctx, groupID)
	if err != nil {
		if ctx.Err() == nil {
			slog.WarnContext(ctx, "group_degrade_check.read_interception_stats_failed", "group_id", groupID, "error", err)
		}
		return nil
	}
	return stats
}

// GetGroupStatus returns the runtime snapshot for a group (and computes next_run_at if enabled).
func (s *GroupDegradeCheckService) GetGroupStatus(groupID int64, policy GroupDegradeCheckPolicy) GroupDegradeCheckRuntimeStatus {
	if s == nil || groupID <= 0 {
		return GroupDegradeCheckRuntimeStatus{}
	}
	now := s.now()
	s.mu.Lock()
	defer s.mu.Unlock()
	entry := s.ensureEntryLocked(groupID)
	if !policy.Enabled || policy.IntervalMinutes <= 0 {
		entry.nextRunAt = time.Time{}
	} else if entry.nextRunAt.IsZero() || entry.intervalMinutes != policy.IntervalMinutes || entry.revision != policy.Revision {
		entry.intervalMinutes = policy.IntervalMinutes
		entry.revision = policy.Revision
		entry.nextRunAt = now.Add(time.Duration(policy.IntervalMinutes) * time.Minute)
	}

	out := GroupDegradeCheckRuntimeStatus{
		Running:   entry.running,
		LastError: entry.lastError,
	}
	if !entry.nextRunAt.IsZero() && policy.Enabled && policy.IntervalMinutes > 0 {
		out.NextRunAt = entry.nextRunAt.UTC().Format(time.RFC3339)
	}
	if entry.lastRun != nil {
		cp := *entry.lastRun
		if len(entry.lastRun.DegradedAccounts) > 0 {
			cp.DegradedAccounts = append([]GroupDegradeCheckDegradedItem(nil), entry.lastRun.DegradedAccounts...)
		} else {
			cp.DegradedAccounts = []GroupDegradeCheckDegradedItem{}
		}
		out.LastRun = &cp
	}
	return out
}

func (s *GroupDegradeCheckService) ensureEntryLocked(groupID int64) *groupDegradeScheduleEntry {
	entry, ok := s.schedules[groupID]
	if !ok {
		entry = &groupDegradeScheduleEntry{}
		s.schedules[groupID] = entry
	}
	return entry
}

func (s *GroupDegradeCheckService) tick() {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	groups, err := s.groupRepo.ListActiveByPlatform(ctx, PlatformOpenAI)
	cancel()
	if err != nil {
		slog.Warn("group_degrade_check.list_groups_failed", "error", err)
		return
	}

	now := s.now()
	activeIDs := make(map[int64]struct{}, len(groups))
	var dueGroups []int64

	for _, g := range groups {
		activeIDs[g.ID] = struct{}{}
		pCtx, pCancel := context.WithTimeout(context.Background(), 2*time.Second)
		policy, pErr := s.settingService.groupDegradeCheckPolicy(pCtx, g.ID)
		pCancel()
		if pErr != nil {
			continue
		}

		s.mu.Lock()
		entry := s.ensureEntryLocked(g.ID)
		if !policy.Enabled || policy.IntervalMinutes <= 0 {
			entry.intervalMinutes = policy.IntervalMinutes
			entry.revision = policy.Revision
			entry.nextRunAt = time.Time{}
			s.mu.Unlock()
			continue
		}
		if entry.nextRunAt.IsZero() || entry.intervalMinutes != policy.IntervalMinutes || entry.revision != policy.Revision {
			entry.intervalMinutes = policy.IntervalMinutes
			entry.revision = policy.Revision
			entry.nextRunAt = now.Add(time.Duration(policy.IntervalMinutes) * time.Minute)
			s.mu.Unlock()
			continue
		}
		if !entry.running && !now.Before(entry.nextRunAt) {
			dueGroups = append(dueGroups, g.ID)
		}
		s.mu.Unlock()
	}

	// Clean stale schedule entries for deleted/inactive groups.
	s.mu.Lock()
	for gid, entry := range s.schedules {
		if _, ok := activeIDs[gid]; !ok && !entry.running {
			delete(s.schedules, gid)
		}
	}
	s.mu.Unlock()

	for _, gid := range dueGroups {
		select {
		case <-s.stopCh:
			return
		default:
		}
		s.wg.Add(1)
		go func(groupID int64) {
			defer s.wg.Done()
			runCtx, runCancel := context.WithTimeout(context.Background(), 5*time.Minute)
			defer runCancel()
			if _, err := s.RunGroupCheck(runCtx, groupID, "scheduled", false); err != nil && !errors.Is(err, ErrGroupDegradeCheckRunning) && !errors.Is(err, ErrGroupDegradeCheckDisabled) {
				slog.Warn("group_degrade_check.scheduled_run_failed", "group_id", groupID, "error", err)
			}
		}(gid)
	}
}

// RunGroupCheck executes one full generic (non-BPS) fast degradation detection pass on an OpenAI group.
func (s *GroupDegradeCheckService) RunGroupCheck(
	ctx context.Context,
	groupID int64,
	trigger string,
	includePaused bool,
) (*GroupDegradeCheckRunSummary, error) {
	if s == nil || s.settingService == nil || s.accountRepo == nil {
		return nil, ErrGroupDegradeCheckUnavailable
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	policy, err := s.settingService.GetGroupDegradeCheck(ctx, groupID)
	if err != nil {
		return nil, err
	}
	if !policy.Enabled {
		return nil, ErrGroupDegradeCheckDisabled
	}
	release, err := s.acquireDegradeRun(ctx, groupID, policy, trigger)
	if err != nil {
		return nil, err
	}
	defer release()

	startedAt := s.now()
	s.mu.Lock()
	entry := s.ensureEntryLocked(groupID)
	if entry.running {
		s.mu.Unlock()
		return nil, ErrGroupDegradeCheckRunning
	}
	entry.running = true
	entry.lastError = ""
	s.mu.Unlock()

	var runSummary *GroupDegradeCheckRunSummary
	var runErr error
	defer func() {
		finished := s.now()
		policyCtx, policyCancel := context.WithTimeout(context.Background(), 2*time.Second)
		latest, policyErr := s.settingService.GetGroupDegradeCheck(policyCtx, groupID)
		policyCancel()
		if policyErr == nil {
			policy = latest
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		e := s.ensureEntryLocked(groupID)
		e.running = false
		if runSummary != nil {
			cp := *runSummary
			e.lastRun = &cp
		}
		if runErr != nil {
			e.lastError = runErr.Error()
		}
		// Refresh next run schedule against the latest policy revision.
		if policy.Enabled && policy.IntervalMinutes > 0 {
			e.intervalMinutes = policy.IntervalMinutes
			e.revision = policy.Revision
			e.nextRunAt = finished.Add(time.Duration(policy.IntervalMinutes) * time.Minute)
		} else {
			e.nextRunAt = time.Time{}
		}
	}()

	accounts, err := s.accountRepo.ListByGroup(ctx, groupID)
	if err != nil {
		runErr = err
		return nil, err
	}

	targets := make([]Account, 0, len(accounts))
	for _, acc := range accounts {
		if acc.Platform != PlatformOpenAI || acc.Type != AccountTypeOAuth || acc.Status != StatusActive {
			continue
		}
		if acc.IsShadow() || acc.IsOpenAIAgentIdentity() {
			continue
		}
		if !includePaused && !acc.Schedulable {
			continue
		}
		targets = append(targets, acc)
	}

	summary := &GroupDegradeCheckRunSummary{
		GroupID:          groupID,
		Trigger:          trigger,
		StartedAt:        startedAt.UTC().Format(time.RFC3339),
		Total:            len(targets),
		AutoPause:        policy.AutoPause,
		IncludePaused:    includePaused,
		DegradedAccounts: []GroupDegradeCheckDegradedItem{},
	}

	inconclusiveReasons := make(map[string]int)

	if len(targets) > 0 {
		workerCount := fastDegradeDefaultWorkers
		if len(targets) < workerCount {
			workerCount = len(targets)
		}

		jobs := make(chan Account, len(targets))
		for _, acc := range targets {
			jobs <- acc
		}
		close(jobs)

		var sumMu sync.Mutex
		var wg sync.WaitGroup
		for i := 0; i < workerCount; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for acc := range jobs {
					select {
					case <-ctx.Done():
						return
					case <-s.stopCh:
						return
					default:
					}

					accCopy := acc
					select {
					case s.probeSlots <- struct{}{}:
					case <-ctx.Done():
						return
					case <-s.stopCh:
						return
					}
					guard := FastDegradeCheckGuard{Policy: policy, Epoch: Group429Epoch(&accCopy), StartedAt: s.now().UTC().Format("2006-01-02T15:04:05.000000000Z")}
					outcome := s.probeAccount(ctx, &accCopy)
					<-s.probeSlots
					pausedNow := false

					switch outcome.verdict {
					case FastDegradeStatusDegraded:
						pNow, wErr := s.persistAccountVerdict(ctx, &accCopy, groupID, true, policy.AutoPause, trigger, outcome, guard)
						if wErr != nil {
							slog.Warn("group_degrade_check.persist_degraded_failed", "group_id", groupID, "account_id", accCopy.ID, "error", wErr)
							outcome.verdict, outcome.reason = FastDegradeStatusInconclusive, "result_not_applied"
						} else {
							pausedNow = pNow
						}
					case FastDegradeStatusNormal:
						if _, wErr := s.persistAccountVerdict(ctx, &accCopy, groupID, false, false, trigger, outcome, guard); wErr != nil {
							slog.Warn("group_degrade_check.persist_normal_failed", "group_id", groupID, "account_id", accCopy.ID, "error", wErr)
							outcome.verdict, outcome.reason = FastDegradeStatusInconclusive, "result_not_applied"
						}
					default:
						// Inconclusive: never mark degraded, never pause, never erase existing markers.
					}

					sumMu.Lock()
					if outcome.usedWS {
						summary.WSFallbacks++
					}
					switch outcome.verdict {
					case FastDegradeStatusNormal:
						summary.Normal++
					case FastDegradeStatusDegraded:
						summary.Degraded++
						if pausedNow {
							summary.Paused++
						}
						if len(summary.DegradedAccounts) < fastDegradeMaxItemPreview {
							summary.DegradedAccounts = append(summary.DegradedAccounts, GroupDegradeCheckDegradedItem{
								AccountID:   accCopy.ID,
								AccountName: accCopy.Name,
								Reason:      outcome.reason,
								Message:     outcome.message,
								Paused:      pausedNow,
							})
						}
					default:
						summary.Inconclusive++
						rKey := strings.TrimSpace(outcome.reason)
						if rKey == "" {
							rKey = "unknown"
						}
						inconclusiveReasons[rKey]++
					}
					sumMu.Unlock()
				}
			}()
		}
		wg.Wait()
	}

	finishedAt := s.now()
	summary.Inconclusive += summary.Total - summary.Normal - summary.Degraded - summary.Inconclusive
	runErr = ctx.Err()
	summary.FinishedAt = finishedAt.UTC().Format(time.RFC3339)
	summary.DurationMs = finishedAt.Sub(startedAt).Milliseconds()
	runSummary = summary

	slog.Info("group_degrade_check.completed",
		"group_id", groupID,
		"trigger", trigger,
		"total", summary.Total,
		"normal", summary.Normal,
		"degraded", summary.Degraded,
		"paused", summary.Paused,
		"inconclusive", summary.Inconclusive,
		"ws_fallbacks", summary.WSFallbacks,
		"inconclusive_reasons", formatFastDegradeReasonCounts(inconclusiveReasons),
		"auto_pause", policy.AutoPause,
		"duration_ms", summary.DurationMs,
	)

	return summary, runErr
}

func formatFastDegradeReasonCounts(counts map[string]int) string {
	if len(counts) == 0 {
		return ""
	}
	keys := make([]string, 0, len(counts))
	for k := range counts {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, fmt.Sprintf("%s:%d", k, counts[k]))
	}
	return strings.Join(parts, ",")
}

func (s *GroupDegradeCheckService) persistAccountVerdict(
	ctx context.Context,
	account *Account,
	groupID int64,
	degraded bool,
	autoPause bool,
	trigger string,
	outcome fastDegradeProbeOutcome,
	guard FastDegradeCheckGuard,
) (bool, error) {
	nowISO := s.now().UTC().Format(time.RFC3339)
	method := strings.TrimSpace(outcome.method)
	if method == "" {
		method = fastDegradeMethodHTTP
	}
	payload := map[string]any{
		"degraded":         degraded,
		"status":           outcome.verdict,
		"reason":           outcome.reason,
		"message":          outcome.message,
		"probe_model":      FastDegradeProbeModel,
		"method":           method,
		"group_id":         groupID,
		"checked_at":       nowISO,
		"trigger":          trigger,
		"probe_started_at": guard.StartedAt,
	}
	if degraded {
		payload["degraded_since"] = nowISO
	}

	if writer, ok := s.accountRepo.(FastDegradeCheckAccountWriter); ok {
		pausedNow, err := writer.ApplyFastDegradeCheckResult(ctx, account.ID, groupID, degraded, autoPause, payload, guard)
		if err != nil {
			return false, err
		}
		if pausedNow && s.runtimeBlocker != nil {
			s.runtimeBlocker.BlockAccountScheduling(account, time.Time{}, "group_degrade_auto_pause")
		}
		return pausedNow, nil
	}

	return false, ErrGroupDegradeCheckUnavailable
}

// shouldFallbackToWSProbe returns true when HTTP failed due to rate limiting (e.g. degraded-account
// 429 route_rate_limit_exceeded storm), transient 5xx overload, or transport/stream errors.
// Codex WebSocket uses an independent upgrade/transport path that penetrates HTTP 429 storms while
// still consuming 0 quota. Auth errors (401/403) do not fall back to WS.
func shouldFallbackToWSProbe(reason string) bool {
	r := strings.ToLower(strings.TrimSpace(reason))
	switch {
	case r == "http_429", r == "network_error", r == "upstream_unavailable":
		return true
	case strings.HasPrefix(r, "http_5"):
		return true
	default:
		return false
	}
}

func isRetryableWSProbeReason(reason string) bool {
	r := strings.ToLower(strings.TrimSpace(reason))
	switch {
	case r == "http_429", r == "ws_429", r == "ws_network_error", r == "ws_write_error", r == "ws_read_error":
		return true
	case strings.HasPrefix(r, "http_5"), strings.HasPrefix(r, "ws_5"):
		return true
	default:
		return false
	}
}

// probeAccount executes a strictly generic (non-BPS), 0-quota Codex OAuth fingerprint probe
// using reasoning.effort="minimal" on gpt-6.2-astra via the account's own proxy/IPv6 egress.
// Primary transport is HTTP POST; on HTTP 429/5xx/network errors it automatically falls back to
// Codex WebSocket (wss://chatgpt.com/backend-api/codex/responses) to penetrate degraded-account
// HTTP route_rate_limit_exceeded storms.
func (s *GroupDegradeCheckService) probeAccount(ctx context.Context, account *Account) fastDegradeProbeOutcome {
	if s.probeFunc != nil {
		return s.probeFunc(ctx, account)
	}
	if account == nil || (s.httpUpstream == nil && s.wsDialer == nil) {
		return fastDegradeProbeOutcome{
			verdict: FastDegradeStatusInconclusive,
			reason:  "upstream_unavailable",
			message: "HTTP/WS upstream unavailable",
		}
	}

	probeCtx, cancel := context.WithTimeout(ctx, fastDegradeProbeTimeout)
	defer cancel()

	// Resolve account proxy (including dedicated IPv6 egress lease).
	proxyURL := ""
	if account.ProxyID != nil {
		resolved, err := resolveOpenAIAccountProxyURL(probeCtx, account, s.proxyRepo)
		if err != nil {
			return fastDegradeProbeOutcome{
				verdict: FastDegradeStatusInconclusive,
				reason:  "proxy_unavailable",
				message: err.Error(),
			}
		}
		proxyURL = resolved
	}

	// Resolve OAuth access token (refreshes automatically when near expiry via OpenAITokenProvider).
	var accessToken string
	if s.tokenProvider != nil {
		tok, err := s.tokenProvider.GetAccessToken(probeCtx, account)
		if err != nil {
			return fastDegradeProbeOutcome{
				verdict: FastDegradeStatusInconclusive,
				reason:  "token_unavailable",
				message: err.Error(),
			}
		}
		accessToken = strings.TrimSpace(tok)
	} else {
		accessToken = strings.TrimSpace(account.GetOpenAIAccessToken())
	}
	if accessToken == "" {
		return fastDegradeProbeOutcome{
			verdict: FastDegradeStatusInconclusive,
			reason:  "missing_access_token",
			message: "No OAuth access token available",
		}
	}

	// 1) Primary HTTP POST probe (fast pooled path for normal accounts).
	var httpOutcome fastDegradeProbeOutcome
	if s.httpUpstream != nil {
		httpOutcome = s.probeAccountHTTP(probeCtx, account, proxyURL, accessToken)
		// If tokenCache returned a stale token while DB already has a newer rotated token, retry once with DB token.
		if httpOutcome.verdict == FastDegradeStatusInconclusive && httpOutcome.reason == "http_401" {
			if dbTok := strings.TrimSpace(account.GetOpenAIAccessToken()); dbTok != "" && dbTok != accessToken {
				accessToken = dbTok
				httpOutcome = s.probeAccountHTTP(probeCtx, account, proxyURL, accessToken)
			}
		}
		if httpOutcome.verdict == FastDegradeStatusNormal || httpOutcome.verdict == FastDegradeStatusDegraded {
			return httpOutcome
		}
		if !shouldFallbackToWSProbe(httpOutcome.reason) || s.wsDialer == nil {
			return httpOutcome
		}
	}

	// 2) WebSocket fallback probe: penetrates HTTP route_rate_limit_exceeded (429) storms and HTTP/2 stream resets.
	if s.wsDialer != nil {
		wsOutcome := s.probeAccountWSWithRetry(probeCtx, account, proxyURL, accessToken)
		wsOutcome.usedWS = true
		if wsOutcome.verdict == FastDegradeStatusNormal || wsOutcome.verdict == FastDegradeStatusDegraded {
			wsOutcome.method = fastDegradeMethodWS
			if httpOutcome.reason != "" && !strings.Contains(wsOutcome.message, "WS") {
				wsOutcome.message = fmt.Sprintf("%s（HTTP %s 后经 WS 通道穿透复检）", wsOutcome.message, httpOutcome.reason)
			}
			return wsOutcome
		}
		if httpOutcome.reason != "" {
			wsOutcome.reason = httpOutcome.reason + "+" + wsOutcome.reason
		}
		return wsOutcome
	}

	return httpOutcome
}

func (s *GroupDegradeCheckService) probeAccountHTTP(
	parentCtx context.Context,
	account *Account,
	proxyURL string,
	accessToken string,
) fastDegradeProbeOutcome {
	httpCtx, cancel := context.WithTimeout(parentCtx, fastDegradeHTTPAttemptTimeout)
	defer cancel()

	payload := map[string]any{
		"model":        FastDegradeProbeModel,
		"instructions": "OK",
		"input": []map[string]any{
			{
				"type": "message",
				"role": "user",
				"content": []map[string]any{
					{"type": "input_text", "text": "1"},
				},
			},
		},
		"reasoning": map[string]any{
			"effort": "minimal",
		},
		"stream": true,
		"store":  false,
	}
	payloadBytes, err := json.Marshal(payload)
	if err != nil {
		return fastDegradeProbeOutcome{
			verdict: FastDegradeStatusInconclusive,
			reason:  "marshal_failed",
			message: err.Error(),
			method:  fastDegradeMethodHTTP,
		}
	}

	req, err := http.NewRequestWithContext(httpCtx, http.MethodPost, chatgptCodexAPIURL, bytes.NewReader(payloadBytes))
	if err != nil {
		return fastDegradeProbeOutcome{
			verdict: FastDegradeStatusInconclusive,
			reason:  "request_build_failed",
			message: err.Error(),
			method:  fastDegradeMethodHTTP,
		}
	}
	req = req.WithContext(WithHTTPUpstreamProfile(req.Context(), HTTPUpstreamProfileOpenAI))
	req.Host = "chatgpt.com"
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+accessToken)
	req.Header.Set("Accept", "text/event-stream")
	req.Header.Set("Accept-Encoding", "identity")
	req.Header.Set("OpenAI-Beta", "responses=experimental")

	canonical := resolveCodexOutboundIdentity("")
	req.Header.Set("Originator", canonical.originator)
	if customUA := strings.TrimSpace(account.GetOpenAIUserAgent()); customUA != "" {
		req.Header.Set("User-Agent", customUA)
	} else {
		req.Header.Set("User-Agent", canonical.userAgent)
	}
	setOpenAIChatGPTAccountHeaders(req.Header, account)
	enforceCodexIdentityHeadersWithUA(req.Header, account.GetOpenAIUserAgent())
	account.ApplyHeaderOverrides(httpCtx, req.Header)

	var resp *http.Response
	if s.tlsFPProfileService != nil {
		resp, err = s.httpUpstream.DoWithTLS(req, proxyURL, account.ID, account.Concurrency, s.tlsFPProfileService.ResolveTLSProfile(account))
	} else {
		resp, err = s.httpUpstream.Do(req, proxyURL, account.ID, account.Concurrency)
	}
	if err != nil {
		return fastDegradeProbeOutcome{
			verdict: FastDegradeStatusInconclusive,
			reason:  "network_error",
			message: err.Error(),
			method:  fastDegradeMethodHTTP,
		}
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode == http.StatusOK {
		// Unexpected 200 on effort="minimal": read only the first meaningful SSE event and close immediately.
		firstEvent := readFirstSSEDataEvent(resp.Body, fastDegradeMaxResponseBytes)
		v, r, m := classifyOpenAIFastDegradeResponse(resp.StatusCode, firstEvent, FastDegradeProbeModel)
		return fastDegradeProbeOutcome{verdict: v, reason: r, message: m, method: fastDegradeMethodHTTP}
	}

	body, _ := io.ReadAll(io.LimitReader(resp.Body, fastDegradeMaxResponseBytes))
	v, r, m := classifyOpenAIFastDegradeResponse(resp.StatusCode, body, FastDegradeProbeModel)
	return fastDegradeProbeOutcome{verdict: v, reason: r, message: m, method: fastDegradeMethodHTTP}
}

func (s *GroupDegradeCheckService) probeAccountWSWithRetry(
	parentCtx context.Context,
	account *Account,
	proxyURL string,
	accessToken string,
) fastDegradeProbeOutcome {
	var outcome fastDegradeProbeOutcome
	for attempt := 0; attempt < 2; attempt++ {
		if attempt > 0 {
			delay := s.wsRetryDelay
			if delay <= 0 {
				delay = fastDegradeWSRetryDelay
			}
			timer := time.NewTimer(delay)
			select {
			case <-parentCtx.Done():
				timer.Stop()
				return outcome
			case <-s.stopCh:
				timer.Stop()
				return outcome
			case <-timer.C:
			}
		}
		outcome = s.probeAccountWS(parentCtx, account, proxyURL, accessToken)
		if outcome.verdict == FastDegradeStatusNormal || outcome.verdict == FastDegradeStatusDegraded {
			return outcome
		}
		if !isRetryableWSProbeReason(outcome.reason) {
			return outcome
		}
	}
	return outcome
}

func (s *GroupDegradeCheckService) probeAccountWS(
	parentCtx context.Context,
	account *Account,
	proxyURL string,
	accessToken string,
) fastDegradeProbeOutcome {
	wsCtx, cancel := context.WithTimeout(parentCtx, fastDegradeWSAttemptTimeout)
	defer cancel()

	wsURL := strings.TrimSpace(s.wsProbeURL)
	if wsURL == "" {
		wsURL = chatgptCodexWSURL
	}

	headers := make(http.Header)
	headers.Set("Authorization", "Bearer "+accessToken)
	headers.Set("OpenAI-Beta", openAIWSBetaV2Value)
	canonical := resolveCodexOutboundIdentity("")
	headers.Set("Originator", canonical.originator)
	if customUA := strings.TrimSpace(account.GetOpenAIUserAgent()); customUA != "" {
		headers.Set("User-Agent", customUA)
	} else {
		headers.Set("User-Agent", canonical.userAgent)
	}
	setOpenAIChatGPTAccountHeaders(headers, account)
	enforceCodexIdentityHeadersWithUA(headers, account.GetOpenAIUserAgent())
	account.ApplyHeaderOverrides(wsCtx, headers)

	conn, statusCode, _, err := s.wsDialer.Dial(wsCtx, wsURL, headers, proxyURL)
	if err != nil {
		if statusCode > 0 {
			var hsBody []byte
			var hsErr *openAIWSHandshakeError
			if errors.As(err, &hsErr) && hsErr != nil {
				hsBody = hsErr.Body
			}
			v, r, m := classifyOpenAIFastDegradeResponse(statusCode, hsBody, FastDegradeProbeModel)
			if v == FastDegradeStatusInconclusive && strings.HasPrefix(r, "http_") {
				r = "ws_" + strings.TrimPrefix(r, "http_")
			}
			return fastDegradeProbeOutcome{verdict: v, reason: r, message: m, method: fastDegradeMethodWS, usedWS: true}
		}
		return fastDegradeProbeOutcome{
			verdict: FastDegradeStatusInconclusive,
			reason:  "ws_network_error",
			message: err.Error(),
			method:  fastDegradeMethodWS,
			usedWS:  true,
		}
	}
	defer func() { _ = conn.Close() }()

	wsPayload := map[string]any{
		"type":         "response.create",
		"model":        FastDegradeProbeModel,
		"instructions": "OK",
		"input": []map[string]any{
			{
				"type": "message",
				"role": "user",
				"content": []map[string]any{
					{"type": "input_text", "text": "1"},
				},
			},
		},
		"reasoning": map[string]any{
			"effort": "minimal",
		},
		"store": false,
	}
	if err := conn.WriteJSON(wsCtx, wsPayload); err != nil {
		return fastDegradeProbeOutcome{
			verdict: FastDegradeStatusInconclusive,
			reason:  "ws_write_error",
			message: err.Error(),
			method:  fastDegradeMethodWS,
			usedWS:  true,
		}
	}

	for frameIdx := 0; frameIdx < fastDegradeWSMaxReadFrames; frameIdx++ {
		rawMsg, err := conn.ReadMessage(wsCtx)
		if err != nil {
			return fastDegradeProbeOutcome{
				verdict: FastDegradeStatusInconclusive,
				reason:  "ws_read_error",
				message: err.Error(),
				method:  fastDegradeMethodWS,
				usedWS:  true,
			}
		}
		var ev struct {
			Type   string `json:"type"`
			Status int    `json:"status"`
			Error  *struct {
				Type    string `json:"type"`
				Code    string `json:"code"`
				Message string `json:"message"`
			} `json:"error"`
			Response *struct {
				Model string `json:"model"`
				Error *struct {
					Type    string `json:"type"`
					Code    string `json:"code"`
					Message string `json:"message"`
				} `json:"error"`
			} `json:"response"`
		}
		if json.Unmarshal(rawMsg, &ev) != nil {
			continue
		}

		switch strings.ToLower(strings.TrimSpace(ev.Type)) {
		case "error", "response.failed":
			effStatus := ev.Status
			if effStatus <= 0 {
				errCode, errType := "", ""
				if ev.Error != nil {
					errCode = ev.Error.Code
					errType = ev.Error.Type
				} else if ev.Response != nil && ev.Response.Error != nil {
					errCode = ev.Response.Error.Code
					errType = ev.Response.Error.Type
				}
				effStatus = inferWSFrameHTTPStatus(errCode, errType)
			}
			v, r, m := classifyOpenAIFastDegradeResponse(effStatus, rawMsg, FastDegradeProbeModel)
			if v == FastDegradeStatusInconclusive && strings.HasPrefix(r, "http_") {
				r = "ws_" + strings.TrimPrefix(r, "http_")
			}
			return fastDegradeProbeOutcome{verdict: v, reason: r, message: m, method: fastDegradeMethodWS, usedWS: true}
		case "response.created":
			v, r, m := classifyOpenAIFastDegradeResponse(http.StatusOK, rawMsg, FastDegradeProbeModel)
			return fastDegradeProbeOutcome{verdict: v, reason: r, message: m, method: fastDegradeMethodWS, usedWS: true}
		default:
			// Ignore preamble metadata frames such as codex.rate_limits and codex.response.metadata.
			continue
		}
	}

	return fastDegradeProbeOutcome{
		verdict: FastDegradeStatusInconclusive,
		reason:  "ws_no_terminal_frame",
		message: "WS 未在限定帧内返回判定事件（跳过）",
		method:  fastDegradeMethodWS,
		usedWS:  true,
	}
}

func inferWSFrameHTTPStatus(code, errType string) int {
	combined := strings.ToLower(strings.TrimSpace(code) + " " + strings.TrimSpace(errType))
	switch {
	case strings.Contains(combined, "rate_limit"), strings.Contains(combined, "usage_limit"), strings.Contains(combined, "too_many_requests"):
		return http.StatusTooManyRequests
	case strings.Contains(combined, "token_expired"), strings.Contains(combined, "token_revoked"), strings.Contains(combined, "unauthorized"), strings.Contains(combined, "invalid_api_key"):
		return http.StatusUnauthorized
	case strings.Contains(combined, "forbidden"):
		return http.StatusForbidden
	case strings.Contains(combined, "server_error"), strings.Contains(combined, "overloaded"), strings.Contains(combined, "service_unavailable"):
		return http.StatusServiceUnavailable
	default:
		return http.StatusBadRequest
	}
}

func readFirstSSEDataEvent(r io.Reader, limit int64) []byte {
	scanner := bufio.NewScanner(io.LimitReader(r, limit))
	scanner.Buffer(make([]byte, 0, 4096), int(limit))
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if !strings.HasPrefix(line, "data:") {
			continue
		}
		data := strings.TrimSpace(strings.TrimPrefix(line, "data:"))
		if data == "" || data == "[DONE]" {
			continue
		}
		var ev struct {
			Type string `json:"type"`
		}
		if json.Unmarshal([]byte(data), &ev) == nil {
			switch ev.Type {
			case "response.created", "error", "response.failed":
				return []byte(data)
			}
		}
	}
	return nil
}

// isSameOpenAIModelOrDateSnapshot matches exact model or dated snapshots (e.g. gpt-6.2-astra-2026-11-01).
func isSameOpenAIModelOrDateSnapshot(requested, actual string) bool {
	req := strings.ToLower(strings.TrimSpace(requested))
	act := strings.ToLower(strings.TrimSpace(actual))
	if req == "" || act == "" {
		return false
	}
	if req == act {
		return true
	}
	if strings.HasPrefix(act, req+"-") {
		suffix := strings.TrimPrefix(act, req+"-")
		return fastDegradeDateSuffixRe.MatchString(suffix)
	}
	return false
}

// classifyOpenAIFastDegradeResponse implements the strict 3-state classifier for the generic
// (non-BPS) effort="minimal" probe on gpt-6.2-astra.
//
// Rules:
//   - HTTP 400 unsupported_value / "Supported values are:":
//   - includes 'none' -> degraded (routed to Luna degrade base)
//   - includes valid effort set ('low'/'medium'/'high'/'max') without 'none' -> normal
//   - HTTP 400/404 model_not_found / model_not_in_accessible_catalog / degrade slug -> degraded
//   - HTTP 200 (effort="minimal" accepted or silent model rewrite) -> degraded
//   - HTTP 401/403/429/5xx / unknown -> inconclusive (never false-positive, never pause)
func classifyOpenAIFastDegradeResponse(status int, body []byte, requestedModel string) (string, string, string) {
	if status == http.StatusUnauthorized || status == http.StatusForbidden || status == http.StatusTooManyRequests || status >= 500 || status <= 0 {
		return FastDegradeStatusInconclusive, fmt.Sprintf("http_%d", status), fmt.Sprintf("上游返回 HTTP %d（不确定，跳过）", status)
	}

	rawText := strings.TrimSpace(string(body))
	var parsed struct {
		Type   string `json:"type"`
		Detail string `json:"detail"`
		Error  *struct {
			Type      string `json:"type"`
			Code      string `json:"code"`
			Message   string `json:"message"`
			Param     string `json:"param"`
			Subreason string `json:"subreason"`
		} `json:"error"`
		Response *struct {
			Model string `json:"model"`
			Error *struct {
				Code    string `json:"code"`
				Message string `json:"message"`
			} `json:"error"`
		} `json:"response"`
	}
	_ = json.Unmarshal(body, &parsed)

	errCode := ""
	errParam := ""
	errType := ""
	errSubreason := ""
	errMsg := ""
	if parsed.Error != nil {
		errCode = strings.ToLower(strings.TrimSpace(parsed.Error.Code))
		errParam = strings.ToLower(strings.TrimSpace(parsed.Error.Param))
		errType = strings.ToLower(strings.TrimSpace(parsed.Error.Type))
		errSubreason = strings.ToLower(strings.TrimSpace(parsed.Error.Subreason))
		errMsg = strings.TrimSpace(parsed.Error.Message)
	}
	if errMsg == "" && parsed.Response != nil && parsed.Response.Error != nil {
		if errCode == "" {
			errCode = strings.ToLower(strings.TrimSpace(parsed.Response.Error.Code))
		}
		errMsg = strings.TrimSpace(parsed.Response.Error.Message)
	}
	if errMsg == "" {
		errMsg = strings.TrimSpace(parsed.Detail)
	}
	if errMsg == "" {
		errMsg = rawText
	}
	lowerMsg := strings.ToLower(errMsg)

	// 1) HTTP 200 SSE fallback inspection (normally effort="minimal" never returns 200 on gpt-6.2-astra).
	if status == http.StatusOK {
		if parsed.Type == "response.created" && parsed.Response != nil {
			actualModel := strings.TrimSpace(parsed.Response.Model)
			if actualModel != "" && !isSameOpenAIModelOrDateSnapshot(requestedModel, actualModel) {
				return FastDegradeStatusDegraded, "silent_model_rewrite", fmt.Sprintf("请求 %s 实际返回模型 %s", requestedModel, actualModel)
			}
			return FastDegradeStatusDegraded, "oauth_minimal_accepted", fmt.Sprintf("模型 %s 异常接受了 effort=minimal（非原生 %s 行为）", requestedModel, requestedModel)
		}
		if parsed.Type != "error" && parsed.Type != "response.failed" {
			return FastDegradeStatusInconclusive, "http_200_unexpected_stream", "上游返回 200 但未识别首包事件"
		}
		// Fall through to error message classification for SSE error events.
		status = inferWSFrameHTTPStatus(errCode, errType)
		if status == http.StatusUnauthorized || status == http.StatusForbidden || status == http.StatusTooManyRequests || status >= 500 {
			return FastDegradeStatusInconclusive, fmt.Sprintf("http_%d", status), "上游流返回暂时错误（不确定，跳过）"
		}
	}
	if status != http.StatusBadRequest && status != http.StatusNotFound {
		return FastDegradeStatusInconclusive, fmt.Sprintf("http_%d_unrecognized", status), "未识别的校验响应（跳过）"
	}

	// 2) Reasoning effort fingerprint: check "Supported values are: ..."
	effortError := errParam == "reasoning.effort" || (errParam == "" && strings.Contains(lowerMsg, "'minimal'") && strings.Contains(lowerMsg, strings.ToLower(requestedModel)))
	if effortError && (errCode == "unsupported_value" || strings.Contains(lowerMsg, "supported values are:")) {
		if m := fastDegradeSupportedValuesRe.FindStringSubmatch(errMsg); len(m) > 1 {
			quoted := fastDegradeSingleQuotedRe.FindAllStringSubmatch(m[1], -1)
			values := make(map[string]struct{}, len(quoted))
			for _, q := range quoted {
				if len(q) > 1 {
					values[strings.ToLower(q[1])] = struct{}{}
				}
			}
			if _, hasNone := values["none"]; hasNone {
				return FastDegradeStatusDegraded, "oauth_minimal_none_supported", fmt.Sprintf("指纹检测到 %s 支持 effort=none（判定被路由至 Luna 降智底座）", requestedModel)
			}
			_, hasLow := values["low"]
			_, hasMedium := values["medium"]
			_, hasHigh := values["high"]
			if hasLow && hasMedium && hasHigh {
				return FastDegradeStatusNormal, "oauth_minimal_normal", fmt.Sprintf("指纹校验正常（%s 支持 low/medium/high/xhigh/max，不含 none）", requestedModel)
			}
		}
	}

	// 3) Model not found / catalog inaccessible / explicit degrade slug leak.
	if errCode == "model_not_found" || errSubreason == "model_not_in_accessible_catalog" || strings.Contains(lowerMsg, "does not exist") || strings.Contains(lowerMsg, "not supported when using codex") {
		if strings.Contains(lowerMsg, "degrade") || strings.Contains(lowerMsg, "codexswic") {
			return FastDegradeStatusDegraded, "model_not_found_degraded", fmt.Sprintf("上游路由至不可用降智模型：%s", truncateDegradeMessage(errMsg))
		}
		if bm := fastDegradeBacktickModelRe.FindStringSubmatch(errMsg); len(bm) > 1 && !isSameOpenAIModelOrDateSnapshot(requestedModel, bm[1]) {
			return FastDegradeStatusDegraded, "model_not_found_degraded", fmt.Sprintf("上游路由至异常模型 %s：%s", bm[1], truncateDegradeMessage(errMsg))
		}
		return FastDegradeStatusDegraded, "model_not_accessible", fmt.Sprintf("账号无权访问 %s（可能已降档或失权）：%s", requestedModel, truncateDegradeMessage(errMsg))
	}

	return FastDegradeStatusInconclusive, fmt.Sprintf("http_%d_unrecognized", status), fmt.Sprintf("未识别响应（HTTP %d）：%s", status, truncateDegradeMessage(errMsg))
}

func truncateDegradeMessage(msg string) string {
	s := strings.TrimSpace(msg)
	runes := []rune(s)
	if len(runes) > 180 {
		return string(runes[:180]) + "..."
	}
	return s
}

// GroupDegradeAccountStopped lets existing OpenAI WebSocket connections drop on the next turn
// immediately after fast degradation auto-pause marks the account unschedulable.
func (s *OpenAIGatewayService) GroupDegradeAccountStopped(ctx context.Context, a *Account) bool {
	if s == nil || a == nil || s.schedulerSnapshot == nil {
		return false
	}
	latest, err := s.schedulerSnapshot.GetAccount(ctx, a.ID)
	if err != nil || latest == nil || latest.Schedulable || latest.Extra == nil {
		return false
	}
	raw, ok := latest.Extra[FastDegradeCheckExtraKey]
	if !ok || raw == nil {
		return false
	}
	m, ok := raw.(map[string]any)
	if !ok {
		return false
	}
	autoPaused, _ := m["auto_paused"].(bool)
	// A later normal fingerprint clears the badge, but must not allow new
	// turns on an existing socket before the administrator resumes scheduling.
	return autoPaused
}
