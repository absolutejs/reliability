import { isDeepStrictEqual } from "node:util";
import { createHash, randomUUID } from "node:crypto";
import {
  WEBHOOK_INBOX_POSTGRES_SCHEMA,
  createPostgresWebhookInboxStore,
  type WebhookIdentity,
} from "./inbox";
import type { TransactionRunner, SqlClient } from "./transaction";
export type ToolApproval = {
  tenant: string;
  account: string;
  businessKey: string;
  authorizationId: string;
  expiresAt: number;
};
export type ToolExecutionRequest = {
  approval: ToolApproval;
  name: string;
  fingerprint: string;
  signal?: AbortSignal;
};
export type ToolLedger<Output> = {
  durable: true;
  execute(
    request: ToolExecutionRequest,
    run: (idempotencyKey: string) => Promise<Output>,
  ): Promise<Output>;
};
// Keep tool rows isolated from sweepers that process all incoming webhooks.
const isolated = (sql: string) =>
  sql.replaceAll("absolute_webhook_inbox", "absolute_ai_tool_calls");
export const TOOL_LEDGER_SCHEMA_SQL =
  isolated(WEBHOOK_INBOX_POSTGRES_SCHEMA) +
  `
CREATE TABLE IF NOT EXISTS absolute_ai_tool_grants(grant_key text PRIMARY KEY, operation text NOT NULL, claimed_at timestamptz NOT NULL DEFAULT now());
CREATE TABLE IF NOT EXISTS absolute_ai_tool_results(operation text PRIMARY KEY, object_key text NOT NULL, digest text NOT NULL);
`;
export type ToolResults<Output> = {
  save(key: string, value: Output): Promise<void>;
  load(key: string): Promise<Output>;
};
type Review<Output> = {
  businessKey: string;
  reviewId: string;
  actor: string;
  reason: string;
  evidence: string;
} & ({ decision: "confirm"; result: Output } | { decision: "no-effect" });
const hash = (...v: unknown[]) =>
  createHash("sha256").update(JSON.stringify(v)).digest("hex");
const valid = (v: unknown) =>
  typeof v === "string" && v.trim() && v.length <= 512 && !v.includes("\0");
function requireValid(v: unknown): asserts v {
  if (!v) throw Error("Invalid tool operation");
}
function outputDigest(value: unknown) {
  const encoded = JSON.stringify(value);
  requireValid(
    typeof encoded === "string" &&
      Buffer.byteLength(encoded) <= 8388608 &&
      isDeepStrictEqual(JSON.parse(encoded), value),
  );
  return hash(encoded);
}
export function createPostgresToolLedger<Output>({
  runner,
  tenant,
  account,
  results,
  leaseMs = 60000,
}: {
  runner: TransactionRunner;
  tenant: string;
  account: string;
  results: ToolResults<Output>;
  leaseMs?: number;
}) {
  requireValid(
    valid(tenant) &&
      valid(account) &&
      typeof runner?.transaction === "function" &&
      typeof results?.load === "function" &&
      typeof results.save === "function" &&
      Number.isSafeInteger(leaseMs) &&
      leaseMs >= 1000 &&
      leaseMs <= 3600000,
  );
  const provider = "ai-tool",
    streamId = hash(tenant, account);
  const identity = (businessKey: string): WebhookIdentity => ({
    provider,
    streamId,
    eventId: businessKey,
  });
  const operation = (businessKey: string) => hash(streamId, businessKey);
  const store = (tx: TransactionRunner) =>
    createPostgresWebhookInboxStore<{ fingerprint: string }>({
      transaction: (fn) =>
        tx.transaction((sql) =>
          fn({
            query: (q, v) =>
              sql.query(isolated(q).replaceAll("::jsonb", "::text::jsonb"), v),
          }),
        ),
    });
  const inside = (sql: SqlClient) => store({ transaction: (fn) => fn(sql) });
  const calls = store(runner);
  async function read(object_key: unknown, digest: unknown) {
    requireValid(valid(object_key));
    const value = await results.load(String(object_key));
    requireValid(outputDigest(value) === digest);
    return value;
  }
  async function save(value: Output) {
    const digest = outputDigest(value),
      key = randomUUID();
    await results.save(key, structuredClone(value));
    await read(key, digest);
    return [key, digest];
  }
  async function link(sql: SqlClient, op: string, ref: string[]) {
    await sql.query(
      "INSERT INTO absolute_ai_tool_results(operation,object_key,digest) VALUES($1,$2,$3)",
      [op, ...ref],
    );
  }
  const execute: ToolLedger<Output>["execute"] = async (
    { approval: a, name, fingerprint, signal }: ToolExecutionRequest,
    run,
  ) => {
    const { businessKey, authorizationId, expiresAt } = a;
    const fresh = () => {
      signal?.throwIfAborted();
      requireValid(Number.isSafeInteger(expiresAt) && expiresAt > Date.now());
    };
    requireValid(
      valid(name) &&
        a.tenant === tenant &&
        a.account === account &&
        valid(businessKey) &&
        valid(authorizationId) &&
        typeof fingerprint === "string" &&
        fingerprint.length,
    );
    fresh();
    const key = identity(businessKey),
      op = operation(businessKey);
    const claim = await calls.accept(
      {
        ...key,
        occurredAt: Date.now(),
        payload: { fingerprint: hash(name, fingerprint) },
      },
      { leaseMs },
    );
    const { token } = claim;
    if (!token) {
      const row = await runner.transaction(
        async (sql) =>
          (
            await sql.query(
              "SELECT object_key,digest FROM absolute_ai_tool_results WHERE operation=$1",
              [op],
            )
          ).rows[0],
      );
      if (!row) throw Error("Tool busy or awaiting review");
      return read(row.object_key, row.digest);
    }
    try {
      await runner.transaction(async (sql) => {
        fresh();
        await inside(sql).markExecuting(key, token);
        await sql.query(
          "INSERT INTO absolute_ai_tool_grants(grant_key,operation) VALUES($1,$2)",
          [hash(streamId, authorizationId), op],
        );
      });
    } catch {
      await calls.release(key, token).catch(() => {});
      throw Error("Tool admission failed");
    }
    try {
      fresh();
      const output = await run(op);
      const ref = await save(output);
      await runner.transaction(async (sql) => {
        await inside(sql).complete(key, token);
        await link(sql, op, ref);
      });
      return output;
    } catch (error) {
      await calls.quarantine(key, token).catch(() => {});
      throw error;
    }
  };
  return {
    durable: true as const,
    async lookup({
      businessKey,
      name,
      fingerprint,
    }: {
      businessKey: string;
      name: string;
      fingerprint: string;
    }) {
      requireValid(
        valid(businessKey) &&
          valid(name) &&
          typeof fingerprint === "string" &&
          fingerprint.length,
      );
      const row = await runner.transaction(
        async (sql) =>
          (
            await sql.query(
              "SELECT payload->>'fingerprint' AS binding,completed_at_ms,object_key,digest FROM absolute_ai_tool_calls LEFT JOIN absolute_ai_tool_results ON operation=$4 WHERE provider=$1 AND stream_id=$2 AND event_id=$3",
              [provider, streamId, businessKey, operation(businessKey)],
            )
          ).rows[0],
      );
      if (!row) return undefined;
      requireValid(row.binding === hash(name, fingerprint));
      if (row.completed_at_ms === null) return undefined;
      return structuredClone(await read(row.object_key, row.digest));
    },
    execute,
    pending: () => calls.listIndeterminate({ provider, streamId }),
    async resolve(r: Review<Output>) {
      requireValid(
        valid(r.businessKey) &&
          valid(r.actor) &&
          valid(r.reason) &&
          valid(r.evidence) &&
          valid(r.reviewId) &&
          (r.decision === "confirm" || r.decision === "no-effect"),
      );
      const review = {
        actor: r.actor,
        reason: JSON.stringify({
          reason: r.reason,
          evidence: r.evidence,
          decision: r.decision,
        }),
        reviewId: r.reviewId,
        decision:
          r.decision === "confirm" ? ("confirm" as const) : ("replay" as const),
      };
      const key = identity(r.businessKey),
        op = operation(r.businessKey);
      const ref = r.decision === "confirm" ? await save(r.result) : undefined;
      await runner.transaction(async (sql) => {
        await inside(sql).resolve(key, review);
        if (ref) await link(sql, op, ref);
      });
    },
  };
}

// Canonical JSON for hosts that expose tools through several transports.
export function toolFingerprint(name: string, input: unknown): string {
  const encode = (v: unknown, depth: number): string => {
    if (depth > 48) throw Error("Tool input too deep");
    if (Array.isArray(v))
      return "[" + v.map((x) => encode(x, depth + 1)).join(",") + "]";
    if (v && typeof v === "object") {
      const obj = v as Record<string, unknown>;
      return (
        "{" +
        Object.keys(obj)
          .sort()
          .map((k) => JSON.stringify(k) + ":" + encode(obj[k], depth + 1))
          .join(",") +
        "}"
      );
    }
    if (
      v === null ||
      typeof v === "boolean" ||
      typeof v === "string" ||
      Number.isFinite(v)
    )
      return JSON.stringify(v);
    throw Error("Invalid tool input");
  };
  const result = encode([name, input], 0);
  requireValid(
    valid(name) &&
      Buffer.byteLength(result) <= 1048576 &&
      isDeepStrictEqual(JSON.parse(result), [name, input]),
  );
  return result;
}
