package service

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
)

// Runs have a five-minute deadline. The extra minute keeps the lease valid while
// a canceled HTTP/WS probe closes. Keep the scheduled interval across replicas,
// including an old application instance retained during a rolling deployment.
func (s *GroupDegradeCheckService) acquireDegradeRun(ctx context.Context, groupID int64, policy GroupDegradeCheckPolicy, trigger string) (func(), error) {
	if s.leaderLockCache == nil { // in-memory unit fixtures
		return func() {}, nil
	}
	owner := uuid.NewString()
	key := fmt.Sprintf("group-degrade-run:%d", groupID)
	nextKey := fmt.Sprintf("group-degrade-next:%d:%d", groupID, policy.Revision)
	const lease = 6 * time.Minute
	lockCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	acquired, err := s.leaderLockCache.TryAcquireLeaderLock(lockCtx, key, owner, lease)
	if err != nil {
		return nil, ErrGroupDegradeCheckUnavailable.WithCause(err)
	}
	if !acquired {
		return nil, ErrGroupDegradeCheckRunning
	}
	releaseLock := func() {
		c, done := context.WithTimeout(context.Background(), 2*time.Second)
		defer done()
		_ = s.leaderLockCache.ReleaseLeaderLock(c, key, owner)
	}
	if trigger == "scheduled" {
		acquired, err = s.leaderLockCache.TryAcquireLeaderLock(lockCtx, nextKey, "schedule", lease)
		if err != nil || !acquired {
			releaseLock()
			if err != nil {
				return nil, ErrGroupDegradeCheckUnavailable.WithCause(err)
			}
			return nil, ErrGroupDegradeCheckRunning
		}
	}
	return func() {
		defer releaseLock()
		c, done := context.WithTimeout(context.Background(), 2*time.Second)
		defer done()
		// Only the current run owner reaches this block, so deleting the old
		// interval and setting the next one cannot race another group run.
		if err := s.leaderLockCache.ReleaseLeaderLock(c, nextKey, "schedule"); err != nil {
			return
		}
		if policy.Enabled && policy.IntervalMinutes > 0 {
			_, _ = s.leaderLockCache.TryAcquireLeaderLock(c, nextKey, "schedule", time.Duration(policy.IntervalMinutes)*time.Minute)
		}
	}, nil
}
