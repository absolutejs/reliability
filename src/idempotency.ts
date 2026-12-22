import { active, check, expiry, scopeIssue, text } from "./rules";
import type { SqlClient, TransactionRunner } from "./transaction";
import {
  recordReliabilityProblem,
  recordReliabilitySuccess,
  watchReliabilityCalls,
} from "./healthLog";

export type OperationScope = {
  account?: string;
  key: string;
  namespace: string;
  provider?: string;
  tenant?: string;
};

export type OperationClaim<Result> =
  | { disposition: "claimed"; operationId: string; token: string }
  | { disposition: "completed"; operationId: string; result: Result }
  | { disposition: "conflict"; operationId: string }
  | { disposition: "in-flight"; operationId: string }
  | { disposition: "indeterminate"; operationId: string; reason?: string };

export type IdempotentOperationStore<Result = unknown> = {
  begin: (input: {
    fingerprint: string;
    leaseMs: number;
    now?: number;
    scope: OperationScope;
  }) => Promise<OperationClaim<Result>>;
  complete: (
    operationId: string,
    token: string,
    result: Result,
    now?: number,
  ) => Promise<void>;
  markExecuting: (
    operationId: string,
    token: string,
    now?: number,
  ) => Promise<void>;
  markIndeterminate: (
    operationId: string,
    token: string,
    reason?: string,
    now?: number,
  ) => Promise<void>;
  releasePrepared: (operationId: string, token: string) => Promise<void>;
  renew: (
    operationId: string,
    token: string,
    leaseMs: number,
    now?: number,
  ) => Promise<void>;
};

export const operationId = (scope: OperationScope) => {
  check(scopeIssue((k) => scope?.[k as keyof OperationScope]));
  return JSON.stringify([
    scope.namespace,
    scope.provider ?? null,
    scope.account ?? null,
    scope.tenant ?? null,
    scope.key,
  ]);
};
function guard(state: unknown, until: number, now: number, expected?: string) {
  active(until, now);
  if (expected && state !== expected)
    throw Error("operation must be " + expected);
}
const canonical = (value: unknown): unknown => {
  if (Array.isArray(value)) return value.map(canonical);
  if (value !== null && typeof value === "object") {
    return Object.fromEntries(
      Object.entries(value as Record<string, unknown>)
        .sort(([left], [right]) => left.localeCompare(right))
        .map(([key, item]) => [key, canonical(item)]),
    );
  }
  return value;
};

export const fingerprintPayload = async (payload: unknown) => {
  const bytes = new TextEncoder().encode(JSON.stringify(canonical(payload)));
  const digest = await crypto.subtle.digest("SHA-256", bytes);
  return [...new Uint8Array(digest)]
    .map((value) => value.toString(16).padStart(2, "0"))
    .join("");
};

type Entry<Result> = {
  fingerprint: string;
  leaseUntil: number;
  reason?: string;
  result?: Result;
  state: "completed" | "executing" | "indeterminate" | "prepared";
  token?: string;
};

const createUnwatchedMemoryOperationStore = <
  Result,
>(): IdempotentOperationStore<Result> => {
  const entries = new Map<string, Entry<Result>>();
  const getOwned = (id: string, token: string) => {
    const entry = entries.get(id);
    if (!token || !entry || entry.token !== token)
      throw new Error("invalid operation fencing token");
    return entry;
  };
  return {
    begin: async ({ fingerprint, leaseMs, now = Date.now(), scope }) => {
      check(text(fingerprint, "fingerprint"));
      const leaseUntil = expiry(now, leaseMs);
      const id = operationId(scope);
      const found = entries.get(id);
      if (found !== undefined && found.fingerprint !== fingerprint) {
        return { disposition: "conflict", operationId: id };
      }
      if (found?.state === "completed") {
        return {
          disposition: "completed",
          operationId: id,
          result: structuredClone(found.result) as Result,
        };
      }
      if (
        found?.state === "indeterminate" ||
        (found?.state === "executing" && found.leaseUntil <= now)
      ) {
        found.state = "indeterminate";
        delete found.token;
        return {
          disposition: "indeterminate",
          operationId: id,
          ...(found.reason ? { reason: found.reason } : {}),
        };
      }
      if (found !== undefined && found.leaseUntil > now) {
        return { disposition: "in-flight", operationId: id };
      }
      const token = crypto.randomUUID();
      entries.set(id, { fingerprint, leaseUntil, state: "prepared", token });
      return { disposition: "claimed", operationId: id, token };
    },
    complete: async (id, token, result, now = Date.now()) => {
      const entry = getOwned(id, token);
      guard(entry.state, entry.leaseUntil, now, "executing");
      entry.result = structuredClone(result);
      entry.state = "completed";
      delete entry.token;
    },
    markExecuting: async (id, token, now = Date.now()) => {
      const entry = getOwned(id, token);
      guard(entry.state, entry.leaseUntil, now, "prepared");
      entry.state = "executing";
    },
    markIndeterminate: async (id, token, reason) => {
      const entry = getOwned(id, token);
      entry.state = "indeterminate";
      entry.reason = reason;
      delete entry.token;
    },
    releasePrepared: async (id, token) => {
      const entry = getOwned(id, token);
      if (entry.state !== "prepared")
        throw new Error("cannot release an operation after execution started");
      entries.delete(id);
    },
    renew: async (id, token, leaseMs, now = Date.now()) => {
      const entry = getOwned(id, token);
      active(entry.leaseUntil, now);
      entry.leaseUntil = expiry(now, leaseMs);
    },
  };
};

export const IDEMPOTENT_OPERATION_POSTGRES_SCHEMA = `
CREATE TABLE IF NOT EXISTS absolute_idempotent_operations (
  operation_id text PRIMARY KEY,
  fingerprint text NOT NULL,
  state text NOT NULL CHECK (state IN ('prepared', 'executing', 'completed', 'indeterminate')),
  fencing_token text,
  lease_until_ms bigint,
  result jsonb,
  reason text,
  updated_at_ms bigint NOT NULL
);
CREATE INDEX IF NOT EXISTS absolute_idempotent_operations_lease_idx
  ON absolute_idempotent_operations (lease_until_ms)
  WHERE state IN ('prepared', 'executing');
`;

const requireOwned = async (
  client: SqlClient,
  id: string,
  token: string,
  now?: number | null,
  expected?: string,
) => {
  const result = await client.query(
    "SELECT state,lease_until_ms FROM absolute_idempotent_operations WHERE operation_id = $1 AND fencing_token = $2 FOR UPDATE",
    [id, token],
  );
  if (result.rows.length !== 1)
    throw new Error("invalid operation fencing token");
  if (now !== undefined)
    guard(
      result.rows[0]?.state,
      Number(result.rows[0]?.lease_until_ms),
      now ?? Date.now(),
      expected,
    );
  return String(result.rows[0]?.state);
};

const createUnwatchedPostgresOperationStore = <Result>(
  runner: TransactionRunner,
): IdempotentOperationStore<Result> => ({
  begin: ({ fingerprint, leaseMs, now = Date.now(), scope }) =>
    runner.transaction(async (client) => {
      check(text(fingerprint, "fingerprint"));
      const leaseUntil = expiry(now, leaseMs);
      const id = operationId(scope);
      // SELECT FOR UPDATE cannot lock a missing row. Elect the first owner
      // through the unique index, then read a competitor in a fresh statement.
      const token = crypto.randomUUID();
      const inserted = await client.query(
        `INSERT INTO absolute_idempotent_operations
          (operation_id, fingerprint, state, fencing_token, lease_until_ms, updated_at_ms)
         VALUES ($1, $2, 'prepared', $3, $4, $5)
         ON CONFLICT (operation_id) DO NOTHING RETURNING operation_id`,
        [id, fingerprint, token, leaseUntil, now],
      );
      if (inserted.rows.length)
        return { disposition: "claimed", operationId: id, token };
      const result = await client.query(
        "SELECT fingerprint, state, fencing_token, lease_until_ms, result, reason FROM absolute_idempotent_operations WHERE operation_id = $1 FOR UPDATE",
        [id],
      );
      const row = result.rows[0];
      if (!row) throw new Error("operation disappeared during claim");
      if (row.fingerprint !== fingerprint)
        return { disposition: "conflict", operationId: id };
      if (row?.state === "completed")
        return {
          disposition: "completed",
          operationId: id,
          result: row.result as Result,
        };
      if (
        row?.state === "indeterminate" ||
        (row?.state === "executing" && Number(row.lease_until_ms) <= now)
      ) {
        await client.query(
          "UPDATE absolute_idempotent_operations SET state = 'indeterminate', fencing_token = NULL, updated_at_ms = $2 WHERE operation_id = $1",
          [id, now],
        );
        return {
          disposition: "indeterminate",
          operationId: id,
          ...(row?.reason ? { reason: String(row.reason) } : {}),
        };
      }
      if (row !== undefined && Number(row.lease_until_ms) > now)
        return { disposition: "in-flight", operationId: id };
      // Only the owner of the locked, expired prepared row may replace its lease.
      await client.query(
        "UPDATE absolute_idempotent_operations SET fencing_token = $2, lease_until_ms = $3, updated_at_ms = $4 WHERE operation_id = $1",
        [id, token, leaseUntil, now],
      );
      return { disposition: "claimed", operationId: id, token };
    }),
  complete: (id, token, result, now) =>
    runner.transaction(async (client) => {
      await requireOwned(client, id, token, now ?? null, "executing");
      await client.query(
        "UPDATE absolute_idempotent_operations SET state = 'completed', result = $3::jsonb, fencing_token = NULL, lease_until_ms = NULL, updated_at_ms = $4 WHERE operation_id = $1 AND fencing_token = $2",
        [id, token, JSON.stringify(result), now ?? Date.now()],
      );
    }),
  markExecuting: (id, token, now) =>
    runner.transaction(async (client) => {
      await requireOwned(client, id, token, now ?? null, "prepared");
      await client.query(
        "UPDATE absolute_idempotent_operations SET state = 'executing', updated_at_ms = $3 WHERE operation_id = $1 AND fencing_token = $2",
        [id, token, now ?? Date.now()],
      );
    }),
  markIndeterminate: (id, token, reason, now = Date.now()) =>
    runner.transaction(async (client) => {
      await requireOwned(client, id, token);
      await client.query(
        "UPDATE absolute_idempotent_operations SET state = 'indeterminate', reason = $3, fencing_token = NULL, lease_until_ms = NULL, updated_at_ms = $4 WHERE operation_id = $1 AND fencing_token = $2",
        [id, token, reason ?? null, now],
      );
    }),
  releasePrepared: (id, token) =>
    runner.transaction(async (client) => {
      const state = await requireOwned(client, id, token);
      if (state !== "prepared")
        throw new Error("cannot release an operation after execution started");
      await client.query(
        "DELETE FROM absolute_idempotent_operations WHERE operation_id = $1 AND fencing_token = $2",
        [id, token],
      );
    }),
  renew: (id, token, leaseMs, now) =>
    runner.transaction(async (client) => {
      await requireOwned(client, id, token, now ?? null);
      await client.query(
        "UPDATE absolute_idempotent_operations SET lease_until_ms = $3, updated_at_ms = $4 WHERE operation_id = $1 AND fencing_token = $2",
        [id, token, expiry(now ?? Date.now(), leaseMs), now ?? Date.now()],
      );
    }),
});

/* The store's own answers, not the store failing: a stale or foreign lease,
 * an operation in the wrong state, or input the caller got wrong. */
const OPERATION_DECISIONS =
  /^(?:invalid operation fencing token|operation must be \w+|cannot release an operation after execution started|operation disappeared during claim|lease expired)$/u;
const isOperationDecision = (error: unknown) =>
  error instanceof TypeError ||
  (error instanceof Error && OPERATION_DECISIONS.test(error.message));

/* Every call is recorded against the store; a claim that finds an operation
 * whose worker stopped mid-way is recorded under its namespace, since only a
 * person (or a reconciler) can say what happened. */
const watchOperationStore = <Result>(
  store: IdempotentOperationStore<Result>,
  label: string,
): IdempotentOperationStore<Result> => {
  const watched = watchReliabilityCalls("store", store, {
    prefix: `${label}.`,
    skip: isOperationDecision,
  });

  return {
    begin: async (input) => {
      const claim = await watched.begin(input);
      const namespace = input.scope.namespace;
      if (claim.disposition === "indeterminate")
        recordReliabilityProblem("operations", namespace, "indeterminate");
      else if (claim.disposition === "claimed")
        recordReliabilitySuccess("operations", namespace);
      return claim;
    },
    complete: (...args) => watched.complete(...args),
    markExecuting: (...args) => watched.markExecuting(...args),
    markIndeterminate: (...args) => watched.markIndeterminate(...args),
    releasePrepared: (...args) => watched.releasePrepared(...args),
    renew: (...args) => watched.renew(...args),
  };
};

export const createMemoryIdempotentOperationStore = <
  Result,
>(): IdempotentOperationStore<Result> =>
  watchOperationStore(
    createUnwatchedMemoryOperationStore<Result>(),
    "memory-operations",
  );

export const createPostgresIdempotentOperationStore = <Result>(
  runner: TransactionRunner,
): IdempotentOperationStore<Result> =>
  watchOperationStore(
    createUnwatchedPostgresOperationStore<Result>(runner),
    "operations",
  );
