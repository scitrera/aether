// Copyright 2026 Scitrera LLC
// SPDX-License-Identifier: Apache-2.0

package tasks

import (
	"context"
	"time"
)

// RetryDuePoolTasks atomically requeues a bounded batch of policy-enabled,
// service-owned pool tasks. Delegated grants are revoked on failure and must
// never be resurrected here. failedAfter is a persisted rollout cutoff, not the
// process start time: historical superseded jobs must not be replayed on upgrade.
func (s *TaskStore) RetryDuePoolTasks(ctx context.Context, before, failedAfter time.Time, limit int) ([]string, error) {
	if failedAfter.IsZero() || limit <= 0 {
		return nil, nil
	}
	rows, err := s.db.QueryContext(ctx, `WITH due AS (SELECT task_id FROM tasks WHERE status = 'failed' AND assignment_mode = 'pool'
            AND next_retry_at IS NOT NULL AND next_retry_at <= $1 AND failed_at >= $2
            AND jsonb_typeof(retry_policy_json) = 'object'
            AND retry_count < max_retries
            AND retry_count < CASE WHEN COALESCE((retry_policy_json->>'max_attempts')::integer, 0) > 0 THEN COALESCE((retry_policy_json->>'max_attempts')::integer, 0) ELSE 3 END
            AND COALESCE(parent_agent_id, '') LIKE 'sv::%'
            AND COALESCE(target_implementation, '') <> ''
            AND COALESCE(authority_mode, '') IN ('', 'direct')
            AND COALESCE(subject_type, '') IN ('', 'sv')
            AND COALESCE(root_subject_type, '') IN ('', 'sv')
            AND authority_grant_id IS NULL
            AND root_authority_grant_id IS NULL
            AND parent_authority_grant_id IS NULL ORDER BY next_retry_at, task_id LIMIT $3 FOR UPDATE SKIP LOCKED)
        UPDATE tasks SET status = 'pending', queued_for_startup = true,
            disconnected_at = NULL, started_at = NULL, failed_at = NULL,
            assigned_to = NULL, assigned_at = NULL, last_heartbeat = NULL,
            next_retry_at = NULL, error_message = NULL, error_type = NULL
        WHERE task_id IN (SELECT task_id FROM due) AND status = 'failed' AND assignment_mode = 'pool'
            AND next_retry_at IS NOT NULL AND next_retry_at <= $1 AND failed_at >= $2
            AND jsonb_typeof(retry_policy_json) = 'object'
            AND retry_count < max_retries
            AND retry_count < CASE WHEN COALESCE((retry_policy_json->>'max_attempts')::integer, 0) > 0 THEN COALESCE((retry_policy_json->>'max_attempts')::integer, 0) ELSE 3 END
            AND COALESCE(parent_agent_id, '') LIKE 'sv::%'
            AND COALESCE(target_implementation, '') <> ''
            AND COALESCE(authority_mode, '') IN ('', 'direct')
            AND COALESCE(subject_type, '') IN ('', 'sv')
            AND COALESCE(root_subject_type, '') IN ('', 'sv')
            AND authority_grant_id IS NULL
            AND root_authority_grant_id IS NULL
            AND parent_authority_grant_id IS NULL
        RETURNING task_id`, before.UTC(), failedAfter.UTC(), limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}
