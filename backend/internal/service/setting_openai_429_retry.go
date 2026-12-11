package service

import (
	"context"
	"time"
)

type openAI429RetryCacheEntry struct {
	limit   int
	expires time.Time
}

// Bound database work during 429 bursts and refresh across instances within one second.
func (s *SettingService) openAI429MaxRetries(ctx context.Context) int {
	if s == nil || s.settingRepo == nil {
		return 10
	}
	if e := s.openAI429RetryCache.Load(); e != nil && time.Now().Before(e.expires) {
		return e.limit
	}
	s.openAI429RetryMu.Lock()
	defer s.openAI429RetryMu.Unlock()
	if e := s.openAI429RetryCache.Load(); e != nil && time.Now().Before(e.expires) {
		return e.limit
	}
	dbCtx, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
	defer cancel()
	limit := 10
	settings, err := s.GetRateLimit429CooldownSettings(dbCtx)
	if err == nil {
		limit = settings.OpenAIOAuthMaxRetries
	}
	s.openAI429RetryCache.Store(&openAI429RetryCacheEntry{limit: limit, expires: time.Now().Add(time.Second)})
	return limit
}

func (s *OpenAIGatewayService) OpenAI429MaxRetries(ctx context.Context) int {
	if s == nil {
		return 10
	}
	return s.settingService.openAI429MaxRetries(ctx)
}
