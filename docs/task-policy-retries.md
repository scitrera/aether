# Automatic retries for service-owned pool tasks

`FailTask` records a policy-derived retry deadline. To enable automatic dispatch
of those due retries, set `AETHER_TASK_RETRY_FAILED_AFTER` on Aether/AetherLite to
an explicit RFC3339 cutover timestamp. Keep that value unchanged across restarts.
An empty value disables this scheduler; an invalid value logs an error and leaves
it disabled. For a first rollout, choose a current cutover so historical failed
jobs that were superseded or manually recovered are not replayed.

Every ten seconds the gateway atomically requeues up to 100 eligible tasks. Both
PostgreSQL and native SQLite support the transition. Online workers receive the
assignment immediately; disconnected workers discover the durable pending queue
on reconnect. Payload and checkpoints remain intact. Retry counters are preserved,
policy attempt limits and retry deadlines are enforced, and concurrent gateways
cannot claim the same failed row twice. Cancellation during backoff clears the
retry deadline and prevents future automatic dispatch.

Eligibility requires a failed pool task, an explicit retry policy, remaining
attempts, a due deadline, a failure at or after the configured cutover, and a
service creator using direct authority without any current/parent/root delegated
grant. Other terminal results, user-owned tasks and other assignment modes are
not automatically restarted. Failure revokes delegated authority; this scheduler
never recreates or bypasses a user grant. Such tasks still need an explicitly
authorized retry. A task stays failed during backoff, with `next_retry_at` carrying
its scheduled recovery time; exhaustion leaves a terminal failure.

This does not make non-idempotent workers safe to repeat. Submit a retry policy
only for repeatable work, and have the worker reuse checkpoints/completed units.
