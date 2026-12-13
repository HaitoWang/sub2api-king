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

const (
	groupDegradeCheckPrefix      = "group_degrade_check:"
	groupDegradeCheckCacheTTL    = time.Second
	groupDegradeCheckMaxRevision = int64(9007199254740991)
	groupDegradeCheckMaxInterval = 1440
)

var (
	ErrGroupDegradeCheckUnsupported = infraerrors.BadRequest("GROUP_DEGRADE_CHECK_UNSUPPORTED", "快速降智检测仅支持 OpenAI 分组")
	ErrGroupDegradeCheckConflict    = infraerrors.New(409, "GROUP_DEGRADE_CHECK_CONFLICT", "此分组的降智检测设置已更新，请重新加载后再保存")
	ErrGroupDegradeCheckUnavailable = infraerrors.New(503, "GROUP_DEGRADE_CHECK_UNAVAILABLE", "暂时无法读取或保存降智检测设置，请稍后重试")
)

// GroupDegradeCheckPolicy defines per-group generic (non-BPS) fast degradation detection settings.
type GroupDegradeCheckPolicy struct {
	Enabled         bool  `json:"enabled"`
	IntervalMinutes int   `json:"interval_minutes"`
	AutoPause       bool  `json:"auto_pause"`
	Revision        int64 `json:"revision"`
}

type groupDegradeCheckCacheEntry struct {
	policy  GroupDegradeCheckPolicy
	expires time.Time
}

// GroupDegradeCheckCompareAndSwapper keeps unrelated setting repository implementations compatible.
type GroupDegradeCheckCompareAndSwapper interface {
	CompareAndSwapGroupDegradeCheck(ctx context.Context, groupID int64, key string, previous *string, next string) (bool, error)
}

func groupDegradeCheckKey(groupID int64) string {
	return groupDegradeCheckPrefix + strconv.FormatInt(groupID, 10)
}

func defaultGroupDegradeCheckPolicy() GroupDegradeCheckPolicy {
	return GroupDegradeCheckPolicy{
		Enabled:         false,
		IntervalMinutes: 0,
		AutoPause:       false,
		Revision:        0,
	}
}

func validateGroupDegradeCheckPolicy(p GroupDegradeCheckPolicy) error {
	if p.IntervalMinutes < 0 || p.IntervalMinutes > groupDegradeCheckMaxInterval || p.Revision < 0 || p.Revision > groupDegradeCheckMaxRevision {
		return infraerrors.BadRequest("GROUP_DEGRADE_CHECK_INVALID", "检测间隔须为 0–1440 分钟的整数（0 表示不自动检测）")
	}
	return nil
}

func decodeGroupDegradeCheckPolicy(raw string) (GroupDegradeCheckPolicy, error) {
	var p GroupDegradeCheckPolicy
	dec := json.NewDecoder(strings.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&p); err != nil {
		return p, err
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		return p, errors.New("invalid degrade check policy document")
	}
	if err := validateGroupDegradeCheckPolicy(p); err != nil {
		return p, err
	}
	if p.Revision < 1 {
		return p, errors.New("invalid degrade check policy revision")
	}
	return p, nil
}

func (s *SettingService) validateGroupDegradeCheck(ctx context.Context, groupID int64) error {
	if groupID <= 0 {
		return ErrGroupNotFound
	}
	if s == nil || s.defaultSubGroupReader == nil || s.settingRepo == nil {
		return ErrGroupDegradeCheckUnavailable
	}
	group, err := s.defaultSubGroupReader.GetByID(ctx, groupID)
	if err != nil {
		return err
	}
	if group == nil || group.ID != groupID {
		return ErrGroupNotFound
	}
	if group.Platform != PlatformOpenAI {
		return ErrGroupDegradeCheckUnsupported
	}
	return nil
}

func (s *SettingService) readGroupDegradeCheck(ctx context.Context, groupID int64) (GroupDegradeCheckPolicy, *string, error) {
	raw, err := s.settingRepo.GetValue(ctx, groupDegradeCheckKey(groupID))
	if errors.Is(err, ErrSettingNotFound) {
		return defaultGroupDegradeCheckPolicy(), nil, nil
	}
	if err != nil {
		return GroupDegradeCheckPolicy{}, nil, ErrGroupDegradeCheckUnavailable.WithCause(err)
	}
	policy, err := decodeGroupDegradeCheckPolicy(raw)
	if err != nil {
		return GroupDegradeCheckPolicy{}, nil, ErrGroupDegradeCheckUnavailable.WithCause(err)
	}
	return policy, &raw, nil
}

func (s *SettingService) GetGroupDegradeCheck(ctx context.Context, groupID int64) (GroupDegradeCheckPolicy, error) {
	if err := s.validateGroupDegradeCheck(ctx, groupID); err != nil {
		return GroupDegradeCheckPolicy{}, err
	}
	policy, _, err := s.readGroupDegradeCheck(ctx, groupID)
	return policy, err
}

// UpdateGroupDegradeCheck atomically saves the group's degrade check policy using optimistic revision CAS.
func (s *SettingService) UpdateGroupDegradeCheck(ctx context.Context, groupID int64, input GroupDegradeCheckPolicy) (GroupDegradeCheckPolicy, error) {
	if err := s.validateGroupDegradeCheck(ctx, groupID); err != nil {
		return GroupDegradeCheckPolicy{}, err
	}
	if err := validateGroupDegradeCheckPolicy(input); err != nil {
		return GroupDegradeCheckPolicy{}, err
	}
	if input.Revision < 0 || input.Revision >= groupDegradeCheckMaxRevision {
		return GroupDegradeCheckPolicy{}, ErrGroupDegradeCheckConflict
	}
	policy, previous, err := s.readGroupDegradeCheck(ctx, groupID)
	if err != nil {
		return GroupDegradeCheckPolicy{}, err
	}
	if policy.Revision != input.Revision {
		return GroupDegradeCheckPolicy{}, ErrGroupDegradeCheckConflict
	}
	writer, ok := s.settingRepo.(GroupDegradeCheckCompareAndSwapper)
	if !ok {
		return GroupDegradeCheckPolicy{}, ErrGroupDegradeCheckUnavailable
	}
	next := input
	next.Revision = policy.Revision + 1
	raw, err := json.Marshal(next)
	if err != nil {
		return GroupDegradeCheckPolicy{}, fmt.Errorf("encode group degrade check policy: %w", err)
	}
	saved, err := writer.CompareAndSwapGroupDegradeCheck(ctx, groupID, groupDegradeCheckKey(groupID), previous, string(raw))
	s.groupDegradeCheckCache.Delete(groupID)
	if err != nil {
		return GroupDegradeCheckPolicy{}, err
	}
	if !saved {
		return GroupDegradeCheckPolicy{}, ErrGroupDegradeCheckConflict
	}
	return next, nil
}

func (s *SettingService) groupDegradeCheckPolicy(ctx context.Context, groupID int64) (GroupDegradeCheckPolicy, error) {
	if s == nil || s.settingRepo == nil || groupID <= 0 {
		return defaultGroupDegradeCheckPolicy(), nil
	}
	if cached, ok := s.groupDegradeCheckCache.Load(groupID); ok {
		if entry, valid := cached.(groupDegradeCheckCacheEntry); valid && time.Now().Before(entry.expires) {
			return entry.policy, nil
		}
	}
	value, err, _ := s.groupDegradeCheckSF.Do(strconv.FormatInt(groupID, 10), func() (any, error) {
		dbCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		p, _, err := s.readGroupDegradeCheck(dbCtx, groupID)
		if err != nil {
			return defaultGroupDegradeCheckPolicy(), err
		}
		s.groupDegradeCheckCache.Store(groupID, groupDegradeCheckCacheEntry{
			policy:  p,
			expires: time.Now().Add(groupDegradeCheckCacheTTL),
		})
		return p, nil
	})
	if err != nil {
		return defaultGroupDegradeCheckPolicy(), err
	}
	policy, valid := value.(GroupDegradeCheckPolicy)
	if !valid {
		return defaultGroupDegradeCheckPolicy(), ErrGroupDegradeCheckUnavailable
	}
	return policy, nil
}
