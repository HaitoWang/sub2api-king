package repository

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	dbent "github.com/Wei-Shaw/sub2api/ent"
	"github.com/Wei-Shaw/sub2api/internal/service"
)

// Commit stop + audit reason atomically. Recheck membership, policy revision and
// manual-reenable generation so a late error cannot undo an administrator action.
func (r *accountRepository) PauseGroup429(ctx context.Context, id int64, epoch string, groupID int64, policy service.Group429AutoPausePolicy, reason map[string]any) (bool, error) {
	if !policy.Enabled {
		return false, nil
	}
	raw, err := json.Marshal(reason)
	if err != nil {
		return false, err
	}
	policyRaw, err := json.Marshal(policy)
	if err != nil {
		return false, err
	}
	client := clientFromContext(ctx, r.client)
	contextTx := dbent.TxFromContext(ctx)
	var tx *dbent.Tx
	if contextTx == nil {
		var txErr error
		tx, txErr = r.client.Tx(ctx)
		if txErr != nil && !errors.Is(txErr, dbent.ErrTxStarted) {
			return false, txErr
		}
		if tx != nil {
			defer func() { _ = tx.Rollback() }()
			client = tx.Client()
		}
	}
	if err := lockLiveGroups(ctx, client, []int64{groupID}); err != nil {
		return false, err
	}
	result, err := client.ExecContext(ctx, `UPDATE accounts a SET schedulable=false,
 extra=COALESCE(a.extra,'{}'::jsonb)||jsonb_build_object('group_429_auto_pause',$3::jsonb),updated_at=NOW()
 WHERE a.id=$1 AND a.deleted_at IS NULL AND a.status='active' AND a.schedulable=true
 AND COALESCE(a.extra->>'group_429_epoch','0')=$2
 AND a.extra->>'codex_usage_updated_at'=$7
 AND a.extra->>'codex_7d_reset_at'=$8
 AND EXISTS(SELECT 1 FROM account_groups ag JOIN groups g ON g.id=ag.group_id
 JOIN settings s ON s.key=$5 AND s.value::jsonb=$6::jsonb
 WHERE ag.account_id=a.id AND ag.group_id=$4 AND g.deleted_at IS NULL AND g.platform='openai')`, id, epoch, string(raw), groupID, fmt.Sprintf("group_429_autopause:%d", groupID), string(policyRaw), reason["quota_updated_at"], reason["quota_reset_at"])
	if err != nil {
		return false, err
	}
	n, err := result.RowsAffected()
	if err != nil || n == 0 {
		return false, err
	}
	if err := enqueueSchedulerOutbox(ctx, client, service.SchedulerOutboxEventAccountChanged, &id, nil, nil); err != nil {
		return false, err
	}
	if tx != nil {
		if err := tx.Commit(); err != nil {
			return false, err
		}
	}
	r.syncSchedulerAccountSnapshot(ctx, id)
	return true, nil
}
