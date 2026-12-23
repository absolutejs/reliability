# @absolutejs/reliability

Provider-neutral reliability primitives for side-effecting integrations:

- checked-out PostgreSQL transactions that keep every statement on one connection;
- scoped, payload-fingerprinted idempotent operations with fencing and an explicit
  `indeterminate` state after an external side effect may have started;
- an atomic webhook inbox with leases, replay claims, completion, and retention purge.

The package has no database-driver dependency. Pass a pool with `connect()` to
`createPostgresTransactionRunner()`, apply the exported schemas, and construct
the stores. A plain pool-level `query()` is intentionally not accepted because
it cannot guarantee transaction connection affinity.

## Installation

```sh
bun add @absolutejs/reliability
```

## Idempotent operations

```ts
import {
	createMemoryIdempotentOperationStore,
	fingerprintPayload,
	operationId
} from '@absolutejs/reliability';

const scope = { tenant: 'tenant-1', key: 'charge-42', namespace: 'charge' };
const id = operationId(scope);
const fingerprint = await fingerprintPayload({ amount: 2500, currency: 'usd' });
const store = createMemoryIdempotentOperationStore();
```

Use `createPostgresIdempotentOperationStore()` in multi-process production deployments. The store fences concurrent claims and preserves an `indeterminate` result when an external side effect may have started but its final outcome is unknown.

## Durable webhook inbox

`createMemoryWebhookInboxStore()` covers tests. `createPostgresWebhookInboxStore()` and `drainWebhookInbox()` provide atomic leases, retries, replay protection, completion, and retention purging for production webhook consumers.

## Migration from 0.1

1. Stop **all** 0.1 readers and writers sharing the table. Back up the database. Apply `WEBHOOK_INBOX_POSTGRES_MIGRATION_0_2` once inside a PostgreSQL transaction with the original primary key name. Fresh installations use `WEBHOOK_INBOX_POSTGRES_SCHEMA` only. The operation table is unchanged. Rolling back after accepting scoped IDs requires restoring or reconciling the backup.
2. Completed rows remain completed. All other legacy rows require review because the old schema recorded no execution boundary. Inspect `listIndeterminate({provider,streamId})` through an authorized operator path. Confirm provider outcomes and stop any still-running handler before replay. A lease cannot stop external work.
3. Replace bare event IDs on mutations with `{provider, streamId, eventId}`. Keep these stable and pass JSON payloads. Changed payloads within a scope are rejected. Use `enqueue(event)` for delayed work, or `accept(event)` and then `deliverWebhookClaim(store,{event:claim.event,token:claim.token},handler)` only when the claim has a token. Filter shared worker drains and purges by provider and optionally stream.
4. Custom stores must atomically fence transitions. Only unstarted claims can be released or reclaimed. Mark execution once before sending, complete with a live token and quarantine failures. The execution marker survives process loss. Operations also require markExecuting before complete. Use positive integer lease lengths long enough for the handler and keep worker clocks aligned. Pool adapters should discard a connection when release receives true.
5. Review an exact attempt with an authenticated actor and reason. Confirm only when the effects succeeded. Replay only after ruling out or reconciling every effect, including partial batch and consent writes. Replay makes the event pending. Decisions stay on the row until retention purge. Export records before purge for longer retention. Purging removes deduplication history.

```ts
const [item] = await inbox.listIndeterminate({ provider, streamId });
if (item) {
  await inbox.resolve(item.event, {
    reviewId: item.reviewId,
    decision: reviewedDecision, // "confirm" or "replay"
    actor: authenticatedOperatorId,
    reason: reviewReason,
  });
}
```

Run `absolute doctor --reliability` or `absolute-doctor --reliability` to inspect supported calls without reading payloads from the database or starting a worker. Verify schema, authorization, driver behavior and real delivery outcomes separately.

## Transaction affinity

`createPostgresTransactionRunner()` checks out one connection for the complete transaction. This prevents transaction statements from accidentally crossing pooled connections.

## Health

`@absolutejs/reliability/health` gives `@absolutejs/health` checks for the
stores and the webhook flow. Nothing needs wiring: the stores and
`drainWebhookInbox` record as they run, in one log per process.

```ts
import { createHealthChecker } from "@absolutejs/health";
import { createReliabilityHealthChecks } from "@absolutejs/reliability/health";

const checker = createHealthChecker({
  checks: createReliabilityHealthChecks({ inboxes: { webhooks: inbox } }),
});
```

| Check                    | Fails when                                                                                                                                                                                         |
| ------------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `reliability_store`      | The inbox, outbox or operation store can't be reached, refuses the app's role or credentials, or its tables are missing.                                                                           |
| `reliability_handlers`   | A provider's webhook handler keeps failing (each failed event is set aside for review).                                                                                                            |
| `reliability_backlog`    | Events wait more than 10 minutes between arriving and being handled.                                                                                                                               |
| `reliability_operations` | Operations are left with an unknown outcome because a worker stopped mid-way.                                                                                                                      |
| `reliability_review`     | Events wait for someone to confirm or replay them. It asks each store in `inboxes`, so it sees events set aside by other instances or before a restart, and is left out when no inboxes are given. |

A stale lease, an unknown event, a conflicting payload, a review that already
moved on and invalid input are the store answering, never failures. Lasting
problems (refused credentials, missing tables) fail at once; others after three
in a row or when half of the recent attempts fail. `@absolutejs/health` is an
optional peer dependency, needed only for this entry point.

## License

BSL-1.1.

## Transactional outbox

Apply `DELIVERY_OUTBOX_POSTGRES_SCHEMA` once and use `createPostgresDeliveryOutboxStore(runner)` for outbound work. It implements the same claim, delivery and review protocol in a dedicated table. Use a transaction runner bound to the current business transaction for enqueue only. Start workers on a separate runner after commit. Keep each destination scoped and stable. Never auto-replay started deliveries with uncertain outcomes.

## Durable tool execution

Apply `TOOL_LEDGER_SCHEMA_SQL` once before traffic. The existing AI table names and grant hashes are preserved. Use `createPostgresToolLedger<Result>({tenant, account, runner, results})` for each authenticated scope. The host validates the exact name and input, grants one authorizationId with a Unix millisecond expiresAt and supplies the same businessKey across retries. Use `toolFingerprint(name,input)` for JSON requests. Keep grants and keys server-owned. Include a stable destination and operation version when two tools have different meanings.

Supply durable, access-controlled, encrypted save and load callbacks. Outputs must round trip exactly through JSON within 8 MiB. Forward the stable operation key to the downstream system. After an interrupted write, fence workers, inspect pending(), and resolve with actor, reason, evidence, businessKey and reviewId. Confirm with the verified result or record no-effect before issuing a fresh grant. Never delete claims to allow retries. Configure a lease long enough to verify storage.

Use ledger.lookup with the exact businessKey, name and fingerprint for read-only reconciliation. Missing or unfinished operations have no confirmed receipt. Absence never proves no effect.
