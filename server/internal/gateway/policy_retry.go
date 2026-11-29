// Copyright 2026 Scitrera LLC
// SPDX-License-Identifier: Apache-2.0

package gateway

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/scitrera/aether/server/internal/logging"
)

// Kept separate from the broad Store interface so custom stores can explicitly
// opt in. Both built-in stores implement the atomic transition.
type policyRetryStore interface {
	RetryDuePoolTasks(context.Context, time.Time, time.Time, int) ([]string, error)
}

const policyRetryCutoffEnv = "AETHER_TASK_RETRY_FAILED_AFTER"

func policyRetryCutoff(value string) (time.Time, error) {
	if value == "" {
		return time.Time{}, nil
	}
	cutoff, err := time.Parse(time.RFC3339Nano, value)
	if err != nil || cutoff.IsZero() {
		return time.Time{}, fmt.Errorf("%s must be a nonzero RFC3339 timestamp", policyRetryCutoffEnv)
	}
	return cutoff, nil
}

func (s *GatewayServer) startPolicyRetryScheduler(ctx context.Context) {
	cutoff, err := policyRetryCutoff(os.Getenv(policyRetryCutoffEnv))
	if err != nil {
		logging.Logger.Error().Err(err).Msg("automatic pool retries disabled: invalid rollout cutoff")
		return
	}
	if cutoff.IsZero() {
		return
	}
	if _, ok := s.taskStore.(policyRetryStore); !ok {
		logging.Logger.Warn().Msg("automatic pool retries disabled: store lacks atomic policy retries")
		return
	}
	go func() {
		ticker := time.NewTicker(10 * time.Second)
		defer ticker.Stop()
		for {
			if ctx.Err() != nil {
				return
			}
			if err := s.retryDuePoolTasks(ctx, time.Now(), cutoff); err != nil && ctx.Err() == nil {
				logging.Logger.Warn().Err(err).Msg("automatic pool retry scan failed")
			}
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
}

func (s *GatewayServer) retryDuePoolTasks(ctx context.Context, now, cutoff time.Time) error {
	store, ok := s.taskStore.(policyRetryStore)
	if !ok {
		return fmt.Errorf("task store lacks atomic policy retries")
	}
	ids, err := store.RetryDuePoolTasks(ctx, now, cutoff, 100)
	if err != nil {
		return err
	}
	for _, id := range ids {
		s.deliverRetriedTask(ctx, id)
	}
	return nil
}
