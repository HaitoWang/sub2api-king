package repository

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	dbent "github.com/Wei-Shaw/sub2api/ent"
	"github.com/Wei-Shaw/sub2api/internal/service"
)

// ApplyFastDegradeCheckResult atomically records fast_degrade_check metadata into accounts.extra
// and, when degraded && autoPause && currently active/schedulable, pauses scheduling in the same transaction.
func (r *accountRepository) ApplyFastDegradeCheckResult(
	ctx context.Context,
	accountID int64,
	groupID int64,
	degraded bool,
	autoPause bool,
	payload map[string]any,
	guard service.FastDegradeCheckGuard,
) (bool, error) {
	if scoped := r.accountTransactionScope(ctx); scoped != r {
		return scoped.ApplyFastDegradeCheckResult(ctx, accountID, groupID, degraded, autoPause, payload, guard)
	}
	if accountID <= 0 || groupID <= 0 || payload == nil || !guard.Policy.Enabled || guard.StartedAt == "" || (autoPause && !guard.Policy.AutoPause) {
		return false, service.ErrFastDegradeResultStale
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return false, err
	}
	policyRaw, err := json.Marshal(guard.Policy)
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

	var pausedNow bool
	var needSnapshotSync bool

	if degraded {
		// Preserve original degraded_since if already marked degraded, and preserve auto_paused/paused_at if already paused.
		// If autoPause && status='active' && schedulable=true, atomically set schedulable=false and record auto_paused=true.
		query := `
WITH target AS (
	SELECT
		id,
		(status = 'active' AND schedulable = TRUE AND $3::boolean = TRUE) AS will_pause,
		(COALESCE(extra -> 'fast_degrade_check' ->> 'degraded', 'false') = 'true') AS was_degraded,
		extra -> 'fast_degrade_check' ->> 'degraded_since' AS prev_degraded_since,
		COALESCE((extra -> 'fast_degrade_check' ->> 'auto_paused')::boolean, FALSE) AS prev_auto_paused,
		extra -> 'fast_degrade_check' ->> 'paused_at' AS prev_paused_at
	FROM accounts
	WHERE id = $1 AND deleted_at IS NULL AND status = 'active' AND platform = 'openai' AND type = 'oauth'
	  AND COALESCE(extra->>'group_429_epoch', '0') = $6
	  AND COALESCE(extra->'fast_degrade_check'->>'probe_started_at', '') <= $7
	  AND EXISTS (
	    SELECT 1 FROM account_groups ag JOIN groups g ON g.id = ag.group_id
	    JOIN settings s ON s.key = 'group_degrade_check:' || $4::bigint::text
	      AND CASE WHEN s.key = 'group_degrade_check:' || $4::bigint::text THEN s.value::jsonb = $5::jsonb ELSE FALSE END
	    WHERE ag.account_id = accounts.id AND ag.group_id = $4 AND g.deleted_at IS NULL AND g.platform = 'openai' AND g.status = 'active'
	  )
	FOR UPDATE
), changed AS (
UPDATE accounts a
SET
	schedulable = CASE WHEN t.will_pause THEN FALSE ELSE a.schedulable END,
	extra = COALESCE(a.extra, '{}'::jsonb) || jsonb_build_object(
		'fast_degrade_check',
		$2::jsonb
		|| CASE
			WHEN t.was_degraded AND t.prev_degraded_since IS NOT NULL AND t.prev_degraded_since <> ''
			THEN jsonb_build_object('degraded_since', t.prev_degraded_since)
			ELSE '{}'::jsonb
		END
		|| CASE
			WHEN t.will_pause
			THEN jsonb_build_object('auto_paused', TRUE, 'paused_at', $2::jsonb ->> 'checked_at')
			WHEN t.prev_auto_paused AND NOT a.schedulable
			THEN jsonb_build_object('auto_paused', TRUE)
				|| CASE WHEN t.prev_paused_at IS NOT NULL THEN jsonb_build_object('paused_at', t.prev_paused_at) ELSE '{}'::jsonb END
			ELSE jsonb_build_object('auto_paused', FALSE)
		END
	),
	updated_at = NOW()
FROM target t
WHERE a.id = t.id
RETURNING a.id, t.will_pause, (t.will_pause OR NOT t.was_degraded) AS changed_state
), recorded AS (
	INSERT INTO group_degrade_interceptions (group_id, account_id, first_paused_at, last_paused_at)
	SELECT $4::bigint, id, statement_timestamp(), statement_timestamp()
	FROM changed WHERE will_pause
	ON CONFLICT (group_id, account_id) DO UPDATE
	SET first_paused_at = LEAST(group_degrade_interceptions.first_paused_at, EXCLUDED.first_paused_at),
	    last_paused_at = GREATEST(group_degrade_interceptions.last_paused_at, EXCLUDED.last_paused_at)
)
SELECT will_pause, changed_state FROM changed`

		rows, qErr := client.QueryContext(ctx, query, accountID, string(raw), autoPause, groupID, string(policyRaw), guard.Epoch, guard.StartedAt)
		if qErr != nil {
			return false, qErr
		}
		if rows.Next() {
			if scanErr := rows.Scan(&pausedNow, &needSnapshotSync); scanErr != nil {
				_ = rows.Close()
				return false, scanErr
			}
		} else {
			rowErr := rows.Err()
			_ = rows.Close()
			if rowErr != nil {
				return false, rowErr
			}
			return false, service.ErrFastDegradeResultStale
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return false, err
		}
		if closeErr := rows.Close(); closeErr != nil {
			return false, closeErr
		}
	} else {
		// Normal verdict: clear degraded marker, never auto-unpause schedulable=false accounts.
		query := `
WITH target AS (
	SELECT
		id,
		$3::boolean AS should_pause,
		(COALESCE(extra -> 'fast_degrade_check' ->> 'degraded', 'false') = 'true') AS was_degraded
	FROM accounts
	WHERE id = $1 AND deleted_at IS NULL AND status = 'active' AND platform = 'openai' AND type = 'oauth'
	  AND COALESCE(extra->>'group_429_epoch', '0') = $6
	  AND COALESCE(extra->'fast_degrade_check'->>'probe_started_at', '') <= $7
	  AND EXISTS (
	    SELECT 1 FROM account_groups ag JOIN groups g ON g.id = ag.group_id
	    JOIN settings s ON s.key = 'group_degrade_check:' || $4::bigint::text
	      AND CASE WHEN s.key = 'group_degrade_check:' || $4::bigint::text THEN s.value::jsonb = $5::jsonb ELSE FALSE END
	    WHERE ag.account_id = accounts.id AND ag.group_id = $4 AND g.deleted_at IS NULL AND g.platform = 'openai' AND g.status = 'active'
	  )
	FOR UPDATE
)
UPDATE accounts a
SET
	extra = COALESCE(a.extra, '{}'::jsonb) || jsonb_build_object(
		'fast_degrade_check',
		$2::jsonb || CASE
			WHEN NOT a.schedulable AND a.extra->'fast_degrade_check'->>'auto_paused' = 'true'
			THEN jsonb_build_object('auto_paused', TRUE, 'paused_at', a.extra->'fast_degrade_check'->>'paused_at')
			ELSE jsonb_build_object('auto_paused', FALSE)
		END
	),
	updated_at = NOW()
FROM target t
WHERE a.id = t.id
RETURNING t.was_degraded`

		rows, qErr := client.QueryContext(ctx, query, accountID, string(raw), false, groupID, string(policyRaw), guard.Epoch, guard.StartedAt)
		if qErr != nil {
			return false, qErr
		}
		if rows.Next() {
			if scanErr := rows.Scan(&needSnapshotSync); scanErr != nil {
				_ = rows.Close()
				return false, scanErr
			}
		} else {
			rowErr := rows.Err()
			_ = rows.Close()
			if rowErr != nil {
				return false, rowErr
			}
			return false, service.ErrFastDegradeResultStale
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return false, err
		}
		if closeErr := rows.Close(); closeErr != nil {
			return false, closeErr
		}
	}

	if needSnapshotSync {
		if err := enqueueSchedulerOutbox(ctx, client, service.SchedulerOutboxEventAccountChanged, &accountID, nil, nil); err != nil {
			return false, err
		}
	}

	if tx != nil {
		if err := tx.Commit(); err != nil {
			return false, err
		}
	}
	if needSnapshotSync {
		r.syncSchedulerAccountSnapshot(ctx, accountID)
	}
	return pausedNow, nil
}

// GroupDegradeInterceptionStats counts accounts, including those since removed from the group.
func (r *accountRepository) GroupDegradeInterceptionStats(ctx context.Context, groupID int64) (*service.GroupDegradeInterceptionStats, error) {
	const query = `
SELECT COUNT(*),
       COUNT(*) FILTER (WHERE (last_paused_at AT TIME ZONE 'Asia/Shanghai')::date =
                              (statement_timestamp() AT TIME ZONE 'Asia/Shanghai')::date)
FROM group_degrade_interceptions
WHERE group_id = $1`
	rows, err := clientFromContext(ctx, r.client).QueryContext(ctx, query, groupID)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return nil, err
		}
		return nil, sql.ErrNoRows
	}
	var stats service.GroupDegradeInterceptionStats
	if err := rows.Scan(&stats.TotalAccounts, &stats.TodayAccounts); err != nil {
		return nil, err
	}
	return &stats, rows.Err()
}
