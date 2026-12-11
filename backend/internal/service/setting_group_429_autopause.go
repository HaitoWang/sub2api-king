package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
)

const group429AutoPausePrefix = "group_429_autopause:"
const group429AutoPauseCacheTTL = time.Second
const group429AutoPauseMaxRevision int64 = 9007199254740991

var (
	ErrGroup429AutoPauseUnsupported = infraerrors.BadRequest("GROUP_429_AUTOPAUSE_UNSUPPORTED", "429 自动停调仅支持 OpenAI 分组")
	ErrGroup429AutoPauseConflict    = infraerrors.New(409, "GROUP_429_AUTOPAUSE_CONFLICT", "此分组的 429 设置已更新，请重新加载后再保存")
	ErrGroup429AutoPauseUnavailable = infraerrors.New(503, "GROUP_429_AUTOPAUSE_UNAVAILABLE", "暂时无法读取或保存 429 设置，请稍后重试")
)

type Group429AutoPausePolicy struct {
	Enabled          bool  `json:"enabled"`
	WindowSeconds    int   `json:"window_seconds"`
	FailureThreshold int   `json:"failure_threshold"`
	QuotaThreshold   int   `json:"quota_threshold"`
	Revision         int64 `json:"revision"`
}

type group429AutoPauseCacheEntry struct {
	policy  Group429AutoPausePolicy
	expires time.Time
}

// This optional capability keeps unrelated setting repository implementations compatible.
type Group429AutoPauseCompareAndSwapper interface {
	CompareAndSwapGroup429AutoPause(ctx context.Context, groupID int64, key string, previous *string, next string) (bool, error)
}

func group429AutoPauseKey(groupID int64) string {
	return group429AutoPausePrefix + strconv.FormatInt(groupID, 10)
}

func defaultGroup429AutoPause() Group429AutoPausePolicy {
	return Group429AutoPausePolicy{WindowSeconds: 60, FailureThreshold: 500, QuotaThreshold: 50}
}
func validateGroup429AutoPausePolicy(p Group429AutoPausePolicy) error {
	if p.WindowSeconds < 10 || p.WindowSeconds > 600 || p.FailureThreshold < 1 || p.FailureThreshold > 10000 || p.QuotaThreshold < 1 || p.QuotaThreshold > 100 || p.Revision < 0 || p.Revision > group429AutoPauseMaxRevision {
		return infraerrors.BadRequest("GROUP_429_AUTOPAUSE_INVALID", "时间窗口须为10–600秒，次数1–10000，周用量门槛1–100%")
	}
	return nil
}
func decodeGroup429AutoPause(raw string) (Group429AutoPausePolicy, error) {
	var p Group429AutoPausePolicy
	dec := json.NewDecoder(strings.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&p); err != nil {
		return p, err
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		return p, errors.New("invalid 429 policy document")
	}
	if err := validateGroup429AutoPausePolicy(p); err != nil {
		return p, err
	}
	if p.Revision < 1 {
		return p, errors.New("invalid 429 policy revision")
	}
	return p, nil
}

func (s *SettingService) validateGroup429AutoPause(ctx context.Context, groupID int64) error {
	if groupID <= 0 {
		return ErrGroupNotFound
	}
	if s == nil || s.defaultSubGroupReader == nil || s.settingRepo == nil {
		return ErrGroup429AutoPauseUnavailable
	}
	group, err := s.defaultSubGroupReader.GetByID(ctx, groupID)
	if err != nil {
		return err
	}
	if group == nil || group.ID != groupID {
		return ErrGroupNotFound
	}
	if group.Platform != PlatformOpenAI {
		return ErrGroup429AutoPauseUnsupported
	}
	return nil
}

func (s *SettingService) readGroup429AutoPause(ctx context.Context, groupID int64) (Group429AutoPausePolicy, *string, error) {
	raw, err := s.settingRepo.GetValue(ctx, group429AutoPauseKey(groupID))
	if errors.Is(err, ErrSettingNotFound) {
		return defaultGroup429AutoPause(), nil, nil
	}
	if err != nil {
		return Group429AutoPausePolicy{}, nil, ErrGroup429AutoPauseUnavailable.WithCause(err)
	}
	policy, err := decodeGroup429AutoPause(raw)
	if err != nil {
		return Group429AutoPausePolicy{}, nil, ErrGroup429AutoPauseUnavailable.WithCause(err)
	}
	return policy, &raw, nil
}

func (s *SettingService) GetGroup429AutoPause(ctx context.Context, groupID int64) (Group429AutoPausePolicy, error) {
	if err := s.validateGroup429AutoPause(ctx, groupID); err != nil {
		return Group429AutoPausePolicy{}, err
	}
	policy, _, err := s.readGroup429AutoPause(ctx, groupID)
	return policy, err
}

// UpdateGroup429AutoPause does not create a row on reads. Revision zero means absent/off.
func (s *SettingService) UpdateGroup429AutoPause(ctx context.Context, groupID int64, input Group429AutoPausePolicy) (Group429AutoPausePolicy, error) {
	if err := s.validateGroup429AutoPause(ctx, groupID); err != nil {
		return Group429AutoPausePolicy{}, err
	}
	if err := validateGroup429AutoPausePolicy(input); err != nil {
		return Group429AutoPausePolicy{}, err
	}
	if input.Revision < 0 || input.Revision >= group429AutoPauseMaxRevision {
		return Group429AutoPausePolicy{}, ErrGroup429AutoPauseConflict
	}
	policy, previous, err := s.readGroup429AutoPause(ctx, groupID)
	if err != nil {
		return Group429AutoPausePolicy{}, err
	}
	if policy.Revision != input.Revision {
		return Group429AutoPausePolicy{}, ErrGroup429AutoPauseConflict
	}
	writer, ok := s.settingRepo.(Group429AutoPauseCompareAndSwapper)
	if !ok {
		return Group429AutoPausePolicy{}, ErrGroup429AutoPauseUnavailable
	}
	next := input
	next.Revision = policy.Revision + 1
	raw, err := json.Marshal(next)
	if err != nil {
		return Group429AutoPausePolicy{}, fmt.Errorf("encode group 429 policy: %w", err)
	}
	saved, err := writer.CompareAndSwapGroup429AutoPause(ctx, groupID, group429AutoPauseKey(groupID), previous, string(raw))
	// Cache expires within one second; persistence also checks the exact revision.
	s.group429AutoPauseCache.Delete(groupID)
	if err != nil {
		return Group429AutoPausePolicy{}, err
	}
	if !saved {
		return Group429AutoPausePolicy{}, ErrGroup429AutoPauseConflict
	}
	return next, nil
}

// Cached reads are used only on real upstream 429s. A failed read never enables stopping.
func (s *SettingService) group429AutoPausePolicy(ctx context.Context, groupID int64) Group429AutoPausePolicy {
	if s == nil || s.settingRepo == nil || groupID <= 0 {
		return defaultGroup429AutoPause()
	}
	if value, ok := s.group429AutoPauseCache.Load(groupID); ok {
		c, valid := value.(group429AutoPauseCacheEntry)
		if !valid {
			panic("invalid group 429 cache entry")
		}
		if time.Now().Before(c.expires) {
			return c.policy
		}
	}
	value, _, _ := s.group429AutoPauseSF.Do(strconv.FormatInt(groupID, 10), func() (any, error) {
		dbCtx, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
		defer cancel()
		p, _, err := s.readGroup429AutoPause(dbCtx, groupID)
		if err != nil {
			p = defaultGroup429AutoPause()
		}
		s.group429AutoPauseCache.Store(groupID, group429AutoPauseCacheEntry{policy: p, expires: time.Now().Add(group429AutoPauseCacheTTL)})
		return p, nil
	})
	policy, valid := value.(Group429AutoPausePolicy)
	if !valid {
		panic("invalid group 429 policy result")
	}
	return policy
}
