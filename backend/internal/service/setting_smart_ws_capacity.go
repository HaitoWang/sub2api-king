package service

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"time"

	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
	"github.com/Wei-Shaw/sub2api/internal/pkg/smartws"
)

const (
	SettingKeySmartWSCapacity = "smartws_pool_limits"
	smartWSCapacityRefresh    = 3 * time.Second
)

var (
	ErrSmartWSCapacityConflict    = infraerrors.New(409, "SMARTWS_CAPACITY_CONFLICT", "连接池设置已被其他管理员更新，请重新加载")
	ErrSmartWSCapacityInvalid     = infraerrors.BadRequest("SMARTWS_CAPACITY_INVALID", "连接数须为正整数，进程上限不能小于单账号上限")
	ErrSmartWSCapacityUnavailable = infraerrors.New(503, "SMARTWS_CAPACITY_UNAVAILABLE", "暂时无法读取或保存连接池设置")
)

type SmartWSCapacity struct {
	PerAccount int   `json:"max_conns_per_account"`
	Total      int   `json:"max_conns_total"`
	Revision   int64 `json:"revision"`
}

type smartWSCapacityWriter interface {
	CompareAndSwapSmartWSCapacity(ctx context.Context, previous *string, next string) (bool, error)
}

func (p SmartWSCapacity) valid() bool {
	return p.PerAccount > 0 && p.Total >= p.PerAccount && int64(p.Total) <= smartws.MaxConfigurableConns &&
		p.Revision >= 0 && p.Revision <= groupSmartWSMaxRevision
}

// The server's startup values are the initial policy until an administrator saves a revision.
func (s *SettingService) SmartWSCapacityDefaults() SmartWSCapacity {
	if s.cfg != nil {
		ws := s.cfg.Gateway.OpenAIWS
		p := SmartWSCapacity{PerAccount: ws.SmartWSMaxConnsPerAccount, Total: ws.SmartWSMaxConnsTotal}
		if p.valid() {
			return p
		}
	}
	return SmartWSCapacity{PerAccount: smartws.DefaultMaxConnsPerAccount, Total: smartws.DefaultMaxConnsTotal}
}

func (s *SettingService) readSmartWSCapacity(ctx context.Context) (SmartWSCapacity, *string, error) {
	if s.settingRepo == nil {
		return SmartWSCapacity{}, nil, ErrSmartWSCapacityUnavailable
	}
	raw, err := s.settingRepo.GetValue(ctx, SettingKeySmartWSCapacity)
	if errors.Is(err, ErrSettingNotFound) {
		return s.SmartWSCapacityDefaults(), nil, nil
	}
	if err != nil {
		return SmartWSCapacity{}, nil, ErrSmartWSCapacityUnavailable.WithCause(err)
	}
	var p SmartWSCapacity
	if json.Unmarshal([]byte(raw), &p) != nil || !p.valid() || p.Revision == 0 {
		return SmartWSCapacity{}, nil, ErrSmartWSCapacityUnavailable
	}
	return p, &raw, nil
}

// Serialize local reads and writes so an older refresh cannot undo a completed update.
func (s *SettingService) GetSmartWSCapacity(ctx context.Context) (SmartWSCapacity, error) {
	s.smartWSCapacityMu.Lock()
	defer s.smartWSCapacityMu.Unlock()
	p, _, err := s.readSmartWSCapacity(ctx)
	if err == nil {
		groupSmartWSUpstreamPool.SetCapacityLimits(p.PerAccount, p.Total)
	}
	return p, err
}

func (s *SettingService) UpdateSmartWSCapacity(ctx context.Context, next SmartWSCapacity) (SmartWSCapacity, error) {
	if !next.valid() || next.Revision >= groupSmartWSMaxRevision {
		return SmartWSCapacity{}, ErrSmartWSCapacityInvalid
	}
	writer, ok := s.settingRepo.(smartWSCapacityWriter)
	if !ok {
		return SmartWSCapacity{}, ErrSmartWSCapacityUnavailable
	}
	s.smartWSCapacityMu.Lock()
	defer s.smartWSCapacityMu.Unlock()
	current, previous, err := s.readSmartWSCapacity(ctx)
	if err != nil {
		return SmartWSCapacity{}, err
	}
	if current.Revision != next.Revision {
		return SmartWSCapacity{}, ErrSmartWSCapacityConflict
	}
	next.Revision++
	raw, err := json.Marshal(next)
	if err != nil {
		return SmartWSCapacity{}, err
	}
	saved, err := writer.CompareAndSwapSmartWSCapacity(ctx, previous, string(raw))
	if err != nil {
		return SmartWSCapacity{}, ErrSmartWSCapacityUnavailable.WithCause(err)
	}
	if !saved {
		return SmartWSCapacity{}, ErrSmartWSCapacityConflict
	}
	groupSmartWSUpstreamPool.SetCapacityLimits(next.PerAccount, next.Total)
	return next, nil
}

// Read once before accepting traffic, then follow changes from other replicas.
// Database failures leave the last working limits in place. No request-path I/O.
func (s *SettingService) startSmartWSCapacitySync() func() {
	ctx, cancel := context.WithCancel(context.Background())
	failed := false
	refresh := func() {
		dbCtx, stop := context.WithTimeout(ctx, time.Second)
		defer stop()
		_, err := s.GetSmartWSCapacity(dbCtx)
		if err != nil && !failed && ctx.Err() == nil {
			slog.Warn("SmartWS capacity refresh failed, keeping previous limits")
		}
		failed = err != nil
	}
	refresh()
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(smartWSCapacityRefresh)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				refresh()
			}
		}
	}()
	return func() { cancel(); <-done }
}
