// Copyright 2026 Scitrera LLC
// SPDX-License-Identifier: Apache-2.0

package sqlite

import (
	"context"
	"time"
)

// RetryDuePoolTasks atomically requeues a bounded batch of policy-enabled,
// service-owned pool tasks. Delegated grants are revoked on failure and must
// never be resurrected here. failedAfter is a persisted rollout cutoff, not the
// process start time: historical superseded jobs must not be replayed on upgrade.
func (s *Store) RetryDuePoolTasks(ctx context.Context, before, failedAfter time.Time, limit int) ([]string, error) {
	if failedAfter.IsZero() || limit <= 0 {
		return nil, nil
	}
	rows, err := s.db.QueryContext(ctx, `WITH due AS (SELECT task_id FROM tasks WHERE status = 'failed' AND assignment_mode = 'pool'
            AND next_retry_at IS NOT NULL AND julianday(next_retry_at) <= julianday($1) AND julianday(failed_at) >= julianday($2)
            AND json_type(retry_policy_json) = 'object'
            AND retry_count < max_retries
            AND retry_count < CASE WHEN COALESCE(json_extract(retry_policy_json, '$.max_attempts'), 0) > 0 THEN COALESCE(json_extract(retry_policy_json, '$.max_attempts'), 0) ELSE 3 END
            AND COALESCE(parent_agent_id, '') LIKE 'sv::%'
            AND COALESCE(target_implementation, '') <> ''
            AND COALESCE(authority_mode, '') IN ('', 'direct')
            AND COALESCE(subject_type, '') IN ('', 'sv')
            AND COALESCE(root_subject_type, '') IN ('', 'sv')
            AND COALESCE(authority_grant_id, '') = ''
            AND COALESCE(root_authority_grant_id, '') = ''
            AND COALESCE(parent_authority_grant_id, '') = '' ORDER BY next_retry_at, task_id LIMIT $3)
        UPDATE tasks SET status = 'pending', queued_for_startup = 1,
            disconnected_at = NULL, started_at = NULL, failed_at = NULL,
            assigned_to = NULL, assigned_at = NULL, last_heartbeat = NULL,
            next_retry_at = NULL, error_message = NULL, error_type = NULL
        WHERE task_id IN (SELECT task_id FROM due) AND status = 'failed' AND assignment_mode = 'pool'
            AND next_retry_at IS NOT NULL AND julianday(next_retry_at) <= julianday($1) AND julianday(failed_at) >= julianday($2)
            AND json_type(retry_policy_json) = 'object'
            AND retry_count < max_retries
            AND retry_count < CASE WHEN COALESCE(json_extract(retry_policy_json, '$.max_attempts'), 0) > 0 THEN COALESCE(json_extract(retry_policy_json, '$.max_attempts'), 0) ELSE 3 END
            AND COALESCE(parent_agent_id, '') LIKE 'sv::%'
            AND COALESCE(target_implementation, '') <> ''
            AND COALESCE(authority_mode, '') IN ('', 'direct')
            AND COALESCE(subject_type, '') IN ('', 'sv')
            AND COALESCE(root_subject_type, '') IN ('', 'sv')
            AND COALESCE(authority_grant_id, '') = ''
            AND COALESCE(root_authority_grant_id, '') = ''
            AND COALESCE(parent_authority_grant_id, '') = ''
        RETURNING task_id`, before.UTC().Format(time.RFC3339Nano), failedAfter.UTC().Format(time.RFC3339Nano), limit)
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
