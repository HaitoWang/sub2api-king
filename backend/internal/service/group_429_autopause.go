package service

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"strings"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
)

const Group429EpochKey = "group_429_epoch"
const Group429PauseKey = "group_429_auto_pause"

type Group429Counter interface {
	RecordGroup429(context.Context, int64, string, string, string, int) (int64, error)
	ClaimGroup429Check(context.Context, int64) (bool, error)
}
type Group429PauseWriter interface {
	PauseGroup429(context.Context, int64, string, int64, Group429AutoPausePolicy, map[string]any) (bool, error)
}

func Group429Epoch(a *Account) string {
	if a == nil || a.Extra == nil || a.Extra[Group429EpochKey] == nil {
		return "0"
	}
	return fmt.Sprint(a.Extra[Group429EpochKey])
}
func group429Quota(a *Account, now time.Time) (float64, bool) {
	if a == nil {
		return 0, false
	}
	updated, err := parseTime(fmt.Sprint(a.Extra["codex_usage_updated_at"]))
	if err != nil || updated.After(now.Add(time.Minute)) || now.Sub(updated) > 5*time.Minute {
		return 0, false
	}
	reset, ok := openAICodexWindowResetAt(a.Extra, "7d")
	if !ok || !reset.After(now) {
		return 0, false
	}
	_, week := openAICanonicalQuotaWindows(a.Extra, now)
	return week.usedPercent, week.hasUsed && !week.reset && !math.IsNaN(week.usedPercent) && !math.IsInf(week.usedPercent, 0) && week.usedPercent >= 0 && week.usedPercent <= 100
}

// Only real upstream generic OAuth 429s qualify, before ordinary retry fast paths.
// Quota exhaustion, image/Spark/model limits and local gateway errors stay separate.
func (s *RateLimitService) observeGroup429(ctx context.Context, a *Account, status int, headers http.Header, body []byte, requestedModel ...string) bool {
	if s == nil || s.settingService == nil || s.accountRepo == nil || status != 429 || !isOpenAIOAuthAccount(a) || a.IsShadow() || !a.Schedulable || a.Status != StatusActive {
		return false
	}
	if isCodexSparkModel(firstRequestedModel(requestedModel)) || isOpenAIImageRateLimitError(status, body) || isOpenAIRequestScopedCapacityShed("", body) {
		return false
	}
	disposition, _ := classifyOpenAIOAuth429(headers, body)
	if disposition != openAIOAuth429Transient {
		return false
	}
	message := strings.ToLower(firstNonEmpty(extractOpenAISSEErrorMessage(body), extractUpstreamErrorMessage(body)))
	if !strings.Contains(message, "rate limit") && !strings.Contains(message, "rate_limit") {
		return false
	}
	requestID, _ := ctx.Value(ctxkey.Group429RequestID).(string)
	if strings.TrimSpace(requestID) == "" {
		return false
	} // no synthetic count for background probes
	counter, ok := s.tempUnschedCache.(Group429Counter)
	if !ok {
		return false
	}
	writer, ok := s.accountRepo.(Group429PauseWriter)
	if !ok {
		return false
	}
	opCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	var fresh *Account
	var quota float64
	for _, groupID := range a.GroupIDs {
		policy := s.settingService.group429AutoPausePolicy(opCtx, groupID)
		if !policy.Enabled {
			continue
		}
		// Separate revisions reset accumulation; each counter includes traffic from
		// every group using this account, irrespective of the request's source group.
		scope := fmt.Sprintf("%d:%d", groupID, policy.Revision)
		count, err := counter.RecordGroup429(opCtx, a.ID, Group429Epoch(a), scope, requestID, policy.WindowSeconds)
		if err != nil {
			slog.Warn("group429.counter_failed", "account_id", a.ID, "error", err)
			continue
		}
		if count < int64(policy.FailureThreshold) {
			continue
		}
		if fresh == nil {
			claimed, err := counter.ClaimGroup429Check(opCtx, a.ID)
			if err != nil || !claimed {
				return false
			}
			fresh, err = s.accountRepo.GetByID(opCtx, a.ID)
			if err != nil || fresh == nil || !fresh.Schedulable || Group429Epoch(fresh) != Group429Epoch(a) {
				return false
			}
			var valid bool
			quota, valid = group429Quota(fresh, time.Now())
			if !valid {
				s.refreshGroup429Quota(fresh)
				return false
			}
		}

		if quota < float64(policy.QuotaThreshold) {
			continue
		}
		reason := map[string]any{"source": "group_429_auto_pause", "group_id": groupID, "window_seconds": policy.WindowSeconds, "failure_count": count, "failure_threshold": policy.FailureThreshold, "quota_updated_at": fmt.Sprint(fresh.Extra["codex_usage_updated_at"]), "quota_reset_at": fmt.Sprint(fresh.Extra["codex_7d_reset_at"]), "quota_used_percent": quota, "quota_threshold": policy.QuotaThreshold, "triggered_at": time.Now().UTC().Format(time.RFC3339Nano), "request_id": requestID}
		reason["message"] = fmt.Sprintf("429自动停调：%d秒内%d个请求，周用量%.1f%%（门槛%d%%），来源分组%d", policy.WindowSeconds, count, quota, policy.QuotaThreshold, groupID)
		saved, err := writer.PauseGroup429(opCtx, a.ID, Group429Epoch(a), groupID, policy, reason)
		if err != nil {
			slog.Error("group429.pause_failed", "account_id", a.ID, "error", err)
			return false
		}
		if !saved {
			return false
		}
		s.notifyAccountSchedulingBlocked(fresh, time.Time{}, "group_429_auto_pause")
		slog.Warn("group429.auto_paused", "account_id", a.ID, "group_id", groupID, "failure_count", count, "window_seconds", policy.WindowSeconds, "quota_used_percent", quota, "request_id", requestID)
		return true
	}
	return false
}

func (s *RateLimitService) refreshGroup429Quota(a *Account) {
	if s.group429UsageProbe == nil {
		return
	}
	if _, loaded := s.group429Refresh.LoadOrStore(a.ID, struct{}{}); loaded {
		return
	}
	go func() {
		defer s.group429Refresh.Delete(a.ID)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := s.group429UsageProbe(ctx, a.ID); err != nil {
			slog.Warn("group429.quota_refresh_failed", "account_id", a.ID, "error", err)
		}
	}()
}

// Existing WS connections must recheck permanent stop between turns.
func (s *OpenAIGatewayService) Group429AccountStopped(ctx context.Context, a *Account) bool {
	if s == nil || a == nil || s.schedulerSnapshot == nil {
		return false
	}
	latest, err := s.schedulerSnapshot.GetAccount(ctx, a.ID)
	return err == nil && latest != nil && !latest.Schedulable && latest.Extra[Group429PauseKey] != nil
}
