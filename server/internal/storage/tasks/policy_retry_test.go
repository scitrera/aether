// Copyright 2026 Scitrera LLC
// SPDX-License-Identifier: Apache-2.0

package tasks_test

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/scitrera/aether/server/internal/storage/tasks"
)

type automaticRetryStore interface {
	RetryDuePoolTasks(context.Context, time.Time, time.Time, int) ([]string, error)
}

func TestPolicyPoolRetries(t *testing.T) {
	for _, backend := range []struct {
		name    string
		factory storeFactory
	}{
		{"sqlite", sqliteNativeFactory}, {"postgres", postgresFactory},
	} {
		t.Run(backend.name, func(t *testing.T) {
			store, db, cleanup := backend.factory(t)
			defer cleanup()
			retry, ok := store.(automaticRetryStore)
			if !ok {
				t.Fatal("built-in store lacks atomic automatic retries")
			}
			ctx := context.Background()
			now := time.Now().UTC().Truncate(time.Second)
			cutoff := now.Add(-time.Hour)
			seed := func() string {
				t.Helper()
				id := uuid.NewString()
				// Valid rows isolate lifecycle behavior from legacy CreateTask
				// JSON/UUID fixture issues on PostgreSQL.
				_, err := db.ExecContext(ctx, `INSERT INTO tasks
                  (task_id, task_type, workspace, status, assignment_mode, task_category,
                   target_implementation, parent_agent_id, retry_policy_json, retry_count, max_retries,
                   next_retry_at, failed_at, assigned_to, payload, checkpoint_data)
                  VALUES ($1, 'synthetic-policy-retry', 'retry-test', 'failed', 'pool', 'regular',
                   'worker', 'sv::producer::test', '{"max_attempts":3}', 1, 3, $2, $3,
                   'sv::worker::old', '{"input":"keep"}', '{"checkpoint":"keep"}')`,
					id, now.Add(-time.Minute).Format(time.RFC3339Nano), now.Add(-2*time.Minute).Format(time.RFC3339Nano))
				if err != nil {
					t.Fatal(err)
				}
				return id
			}
			excluded := []struct{ name, change string }{
				{"cancelled", "status='cancelled'"}, {"completed", "status='completed'"},
				{"running", "status='running'"}, {"no-policy", "retry_policy_json=NULL"},
				{"null-policy", "retry_policy_json='null'"}, {"max-attempts", "retry_count=3"},
				{"policy-limit", `retry_policy_json='{"max_attempts":1}'`},
				{"no-deadline", "next_retry_at=NULL"}, {"not-pool", "assignment_mode='self_assign'"},
				{"user-owner", "parent_agent_id='user::person::test'"},
				{"delegated", "authority_mode='on_behalf_of'"},
				{"current-grant", "authority_grant_id='00000000-0000-0000-0000-000000000001'"},
				{"root-grant", "root_authority_grant_id='00000000-0000-0000-0000-000000000001'"},
				{"parent-grant", "parent_authority_grant_id='00000000-0000-0000-0000-000000000001'"},
				{"user-subject", "subject_type='user'"}, {"root-user", "root_subject_type='user'"},
				{"missing-worker", "target_implementation=NULL"},
			}
			for _, tc := range excluded {
				t.Run(tc.name, func(t *testing.T) {
					id := seed()
					if _, err := db.ExecContext(ctx, "UPDATE tasks SET "+tc.change+" WHERE task_id=$1", id); err != nil {
						t.Fatal(err)
					}
					ids, err := retry.RetryDuePoolTasks(ctx, now, cutoff, 100)
					if err != nil || len(ids) != 0 {
						t.Fatalf("ineligible task requeued: %v %v", ids, err)
					}
				})
			}
			for _, tc := range []struct {
				name, column string
				value        time.Time
			}{
				{"future", "next_retry_at", now.Add(time.Hour)},
				{"historical", "failed_at", cutoff.Add(-time.Second)},
			} {
				t.Run(tc.name, func(t *testing.T) {
					id := seed()
					if _, err := db.ExecContext(ctx, "UPDATE tasks SET "+tc.column+"=$1 WHERE task_id=$2", tc.value.Format(time.RFC3339Nano), id); err != nil {
						t.Fatal(err)
					}
					ids, err := retry.RetryDuePoolTasks(ctx, now, cutoff, 100)
					if err != nil || len(ids) != 0 {
						t.Fatalf("wrong retry window: %v %v", ids, err)
					}
				})
			}
			t.Run("cancel-during-backoff", func(t *testing.T) {
				id := seed()
				if err := store.CancelTask(ctx, id); err != nil {
					t.Fatal(err)
				}
				ids, err := retry.RetryDuePoolTasks(ctx, now, cutoff, 100)
				if err != nil || len(ids) != 0 {
					t.Fatalf("cancelled retry revived: %v %v", ids, err)
				}
				got, err := store.GetTask(ctx, id)
				if err != nil || got.Status != tasks.TaskStatusCancelled || got.NextRetryAt != nil {
					t.Fatalf("cancel failed: %v %v", got, err)
				}
			})
			// Two concurrent schedulers claim at most one batch each. A missing
			// cutoff does not replay a historical backlog. Batches stay bounded.
			first, second := seed(), seed()
			if ids, err := retry.RetryDuePoolTasks(ctx, now, time.Time{}, 100); err != nil || len(ids) != 0 {
				t.Fatalf("missing cutoff: %v %v", ids, err)
			}
			var wg sync.WaitGroup
			seen := make(chan string, 2)
			errs := make(chan error, 2)
			for i := 0; i < 2; i++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					ids, err := retry.RetryDuePoolTasks(ctx, now, cutoff, 1)
					if err != nil {
						errs <- err
						return
					}
					if len(ids) > 1 {
						errs <- fmt.Errorf("unbounded batch: %d", len(ids))
						return
					}
					for _, id := range ids {
						seen <- id
					}
				}()
			}
			wg.Wait()
			close(seen)
			close(errs)
			for err := range errs {
				t.Error(err)
			}
			counts := map[string]int{}
			for id := range seen {
				counts[id]++
			}
			if counts[first] != 1 || counts[second] != 1 || len(counts) != 2 {
				t.Fatalf("lost or duplicate retry: %v", counts)
			}
			for _, id := range []string{first, second} {
				got, err := store.GetTask(ctx, id)
				if err != nil {
					t.Fatal(err)
				}
				if got.Status != tasks.TaskStatusPending || !got.QueuedForStartup || got.RetryCount != 1 || got.AssignedTo != "" || got.NextRetryAt != nil || got.FailedAt != nil || got.CheckpointData["checkpoint"] != "keep" {
					t.Fatalf("retry lost state or retained old assignment: %+v", got)
				}
				if claimed, err := store.ClaimPoolTask(ctx, id, "sv::worker::new"); err != nil || !claimed {
					t.Fatalf("reconnect claim: %v %v", claimed, err)
				}
				// Complete policy lifecycle: failure -> retry -> final failure.
				if err := store.FailTask(ctx, id, "transient"); err != nil {
					t.Fatal(err)
				}
				failed, err := store.GetTask(ctx, id)
				if err != nil {
					t.Fatal(err)
				}
				if failed.RetryCount != 2 || failed.NextRetryAt == nil || failed.RetryPolicy == nil || failed.NextRetryAt.Before(now.Add(-time.Second)) {
					t.Fatalf("failure did not retain retry policy/deadline: count=%d deadline=%v policy=%+v", failed.RetryCount, failed.NextRetryAt, failed.RetryPolicy)
				}

			}
			ids, err := retry.RetryDuePoolTasks(ctx, now.Add(5*time.Minute), cutoff, 100)
			if err != nil || len(ids) != 2 {
				t.Fatalf("second attempts not recovered: %v %v", ids, err)
			}
			for _, id := range ids {
				if claimed, err := store.ClaimPoolTask(ctx, id, "sv::worker::last"); err != nil || !claimed {
					t.Fatalf("last claim: %v %v", claimed, err)
				}
				if err := store.FailTask(ctx, id, "exhausted"); err != nil {
					t.Fatal(err)
				}
			}
			ids, err = retry.RetryDuePoolTasks(ctx, now.Add(6*time.Minute), cutoff, 100)
			if err != nil || len(ids) != 0 {
				t.Fatalf("exhausted tasks retried: %v %v", ids, err)
			}
		})
	}
}
