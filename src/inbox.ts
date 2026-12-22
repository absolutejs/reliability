import { active, check, expiry, identityIssue, integer, text } from "./rules";
import { isDeepStrictEqual } from "node:util";
import type { TransactionRunner } from "./transaction";
import {
  recordReliabilityFailure,
  recordReliabilityProblem,
  recordReliabilitySuccess,
  watchReliabilityCalls,
} from "./healthLog";
export type WebhookIdentity = {
  provider: string;
  streamId: string;
  eventId: string;
};
export type WebhookInboxEvent<P = unknown> = WebhookIdentity & {
  occurredAt: number;
  payload: P;
};
export type WebhookInboxClaim<P = unknown> = {
  disposition: "accepted" | "duplicate" | "indeterminate";
  event: WebhookInboxEvent<P>;
  /** When the store received the event (not when the provider says it
   *  happened). Set on claims from `claimPending`. */
  receivedAt?: number;
  token?: string;
};
type Filter = { provider?: string; streamId?: string };
function filter({ provider, streamId }: Filter) {
  check(
    provider === undefined ? undefined : text(provider, "provider"),
    streamId === undefined ? undefined : text(streamId, "streamId"),
  );
  return { provider, streamId };
}
function matches(key: WebhookIdentity, f: Filter) {
  return (
    (f.provider === undefined || key.provider === f.provider) &&
    (f.streamId === undefined || key.streamId === f.streamId)
  );
}
type Options = Filter & { now?: number; leaseMs?: number; limit?: number };
export type WebhookReview = {
  reviewId: string;
  actor: string;
  reason: string;
  decision: "confirm" | "replay";
};
type Entry<P> = {
  event: WebhookInboxEvent<P>;
  token: string | null;
  until: number;
  reviewId: string | null;
  completed: number | null;
  received: number;
  reviews: (WebhookReview & { at: number })[];
};
type Backend<P> = {
  locked<T>(
    key: WebhookIdentity,
    fn: (entry: Entry<P>, created: boolean) => T,
    insert?: WebhookInboxEvent<P>,
    now?: number,
  ): Promise<T>;
  batch<T>(
    review: boolean,
    now: number,
    limit: number,
    filter: Filter,
    fn: (entry: Entry<P>) => T,
  ): Promise<T[]>;
  purge(before: number, filter: Filter): Promise<number>;
};
export type WebhookInboxStore<P = unknown> = {
  enqueue(
    event: WebhookInboxEvent<P>,
    now?: number,
  ): Promise<WebhookInboxClaim<P>>;
  accept(
    event: WebhookInboxEvent<P>,
    options?: Pick<Options, "leaseMs" | "now">,
  ): Promise<WebhookInboxClaim<P>>;
  claimPending(
    options?: Options,
  ): Promise<(WebhookInboxClaim<P> & { token: string })[]>;
  markExecuting(
    key: WebhookIdentity,
    token: string,
    now?: number,
  ): Promise<void>;
  complete(key: WebhookIdentity, token: string, now?: number): Promise<void>;
  release(key: WebhookIdentity, token: string): Promise<void>;
  quarantine(key: WebhookIdentity, token: string): Promise<void>;
  listIndeterminate(options?: Omit<Options, "leaseMs">): Promise<
    {
      event: WebhookInboxEvent<P>;
      reviewId: string;
      reviews: Entry<P>["reviews"];
    }[]
  >;
  resolve(
    key: WebhookIdentity,
    review: WebhookReview,
    now?: number,
  ): Promise<void>;
  purgeCompleted(before: number, filter?: Filter): Promise<number>;
};
function parts(key: WebhookIdentity) {
  check(identityIssue((k) => key?.[k as keyof WebhookIdentity]));
  return [key.provider, key.streamId, key.eventId];
}
function own<P>(row: Entry<P>, token: string, started: boolean) {
  if (
    !token ||
    row.token !== token ||
    !!row.reviewId !== started ||
    row.completed !== null
  )
    throw Error("invalid webhook inbox fencing token or state");
}
function claim<P>(row: Entry<P>, until: number) {
  row.token = crypto.randomUUID();
  row.until = until;
  return row.token;
}
function clear<P>(row: Entry<P>) {
  row.token = null;
  row.until = 0;
  row.reviewId = null;
}
/* The store's own answers about an event, not the store failing: a stale or
 * foreign lease, an unknown event, a conflicting payload, a review that
 * already moved on, or input the caller got wrong. */
const DECISIONS =
  /^(?:webhook payload conflict|invalid webhook inbox fencing token or state|unknown webhook event|invalid review decision|stale or unavailable webhook review|lease expired|.*\bmust be\b.*)$/u;
export const isReliabilityDecision = (error: unknown) =>
  error instanceof TypeError ||
  (error instanceof Error && DECISIONS.test(error.message));

function inbox<P>(raw: Backend<P>, label: string): WebhookInboxStore<P> {
  const db = watchReliabilityCalls("store", raw, {
    prefix: `${label}.`,
    skip: isReliabilityDecision,
  });
  async function receive(
    input: WebhookInboxEvent<P>,
    now: number,
    leaseMs: number,
    queue: boolean,
  ) {
    const until = expiry(now, leaseMs);
    check(integer(input.occurredAt, "occurredAt", 0));
    // Snapshot before waiting for a connection. Compare the JSON representation stored by PostgreSQL.
    const event = {
      ...input,
      payload: JSON.parse(JSON.stringify(input.payload)) as P,
    };
    return db.locked<WebhookInboxClaim<P>>(
      event,
      (row, created) => {
        if (!isDeepStrictEqual(row.event.payload, event.payload))
          throw Error("webhook payload conflict");
        const copy = structuredClone(row.event);
        if (row.reviewId && row.until <= now)
          return { event: copy, disposition: "indeterminate" };
        if (queue && created) return { event: copy, disposition: "accepted" };
        if (queue || row.completed !== null || row.until > now)
          return { event: copy, disposition: "duplicate" };
        return {
          event: copy,
          disposition: created ? "accepted" : "duplicate",
          token: claim(row, until),
        };
      },
      event,
      now,
    );
  }
  return {
    enqueue: (input, now = Date.now()) => receive(input, now, 1, true),
    accept: (input, { leaseMs = 60000, now = Date.now() } = {}) =>
      receive(input, now, leaseMs, false),
    async claimPending({
      limit = 100,
      leaseMs = 60000,
      now = Date.now(),
      ...f
    } = {}) {
      check(integer(limit, "limit"));
      const until = expiry(now, leaseMs);
      return db.batch(false, now, limit, filter(f), (row) => ({
        event: structuredClone(row.event),
        disposition: "duplicate" as const,
        receivedAt: row.received,
        token: claim(row, until),
      }));
    },
    markExecuting: (key, token, now) =>
      db.locked(key, (row) => {
        own(row, token, false);
        active(row.until, now ?? Date.now());
        row.reviewId = crypto.randomUUID();
      }),
    complete: (key, token, now) =>
      db.locked(key, (row) => {
        own(row, token, true);
        const at = now ?? Date.now();
        active(row.until, at);
        clear(row);
        row.completed = at;
      }),
    release: (key, token) =>
      db.locked(key, (row) => {
        own(row, token, false);
        clear(row);
      }),
    quarantine: (key, token) =>
      db.locked(key, (row) => {
        own(row, token, true);
        row.until = 0;
        row.token = null;
      }),
    async listIndeterminate({ limit = 100, now = Date.now(), ...f } = {}) {
      check(integer(limit, "limit"), integer(now, "timestamp", 0));
      return db.batch(true, now, limit, filter(f), (row) =>
        structuredClone({
          event: row.event,
          reviewId: row.reviewId!,
          reviews: row.reviews,
        }),
      );
    },
    async resolve(key, input, now = Date.now()) {
      const review = { ...input, at: now };
      check(
        text(review.actor, "actor"),
        text(review.reason, "reason"),
        text(review.reviewId, "reviewId"),
        integer(now, "timestamp", 0),
      );
      if (review.decision !== "confirm" && review.decision !== "replay")
        throw Error("invalid review decision");
      return db.locked(key, (row) => {
        if (row.reviewId !== review.reviewId || row.until > now)
          throw Error("stale or unavailable webhook review");
        row.reviews.push(review);
        clear(row);
        if (review.decision === "confirm") row.completed = now;
      });
    },
    async purgeCompleted(before, f = {}) {
      check(integer(before, "retention cutoff", 0));
      return db.purge(before, filter(f));
    },
  };
}
export function createMemoryWebhookInboxStore<P>(): WebhookInboxStore<P> {
  const rows = new Map<string, Entry<P>>();
  return inbox<P>(
    {
      async locked(key, fn, insert, now) {
        const id = JSON.stringify(parts(key)),
          found = rows.get(id);
        if (!found && !insert) throw Error("unknown webhook event");
        const row = found ?? {
          event: insert!,
          token: null,
          until: 0,
          completed: null,
          reviewId: null,
          received: now ?? Date.now(),
          reviews: [],
        };
        const result = fn(row, !found);
        rows.set(id, row);
        return result;
      },
      async batch(review, now, limit, f, fn) {
        const result = [];
        for (const row of rows.values()) {
          if (
            matches(row.event, f) &&
            row.completed === null &&
            !!row.reviewId === review &&
            row.until <= now
          )
            result.push(fn(row));
          if (result.length === limit) break;
        }
        return result;
      },
      async purge(before, f) {
        let count = 0;
        for (const [id, row] of rows)
          if (
            matches(row.event, f) &&
            row.completed !== null &&
            row.completed < before
          ) {
            rows.delete(id);
            count++;
          }
        return count;
      },
    },
    "memory-inbox",
  );
}

export const WEBHOOK_INBOX_POSTGRES_SCHEMA = `
CREATE TABLE IF NOT EXISTS absolute_webhook_inbox (
 event_id text NOT NULL,provider text NOT NULL,stream_id text NOT NULL,
 occurred_at_ms bigint NOT NULL,payload jsonb NOT NULL,fencing_token text,
 lease_until_ms bigint,completed_at_ms bigint,created_at_ms bigint NOT NULL,
 review_id text,reviews jsonb NOT NULL DEFAULT '[]',
 PRIMARY KEY(provider,stream_id,event_id)
);
CREATE INDEX IF NOT EXISTS absolute_webhook_inbox_pending_idx
 ON absolute_webhook_inbox(lease_until_ms,created_at_ms) WHERE completed_at_ms IS NULL;
CREATE INDEX IF NOT EXISTS absolute_webhook_inbox_review_idx
 ON absolute_webhook_inbox(review_id) WHERE review_id IS NOT NULL;
`;
/** One-time migration of the original table. Stop all old workers first. Run in a transaction. */
export const WEBHOOK_INBOX_POSTGRES_MIGRATION_0_2 =
  `
ALTER TABLE absolute_webhook_inbox
 ADD COLUMN review_id text, ADD COLUMN reviews jsonb NOT NULL DEFAULT '[]',
 DROP CONSTRAINT absolute_webhook_inbox_pkey;
ALTER TABLE absolute_webhook_inbox ADD PRIMARY KEY(provider,stream_id,event_id);
UPDATE absolute_webhook_inbox SET review_id=gen_random_uuid()::text,
 fencing_token=NULL,lease_until_ms=NULL WHERE completed_at_ms IS NULL;
` + WEBHOOK_INBOX_POSTGRES_SCHEMA;
const whereKey = "provider=$1 AND stream_id=$2 AND event_id=$3";
function decode<P>(row: Record<string, unknown>): Entry<P> {
  return {
    event: {
      provider: String(row.provider),
      streamId: String(row.stream_id),
      eventId: String(row.event_id),
      payload: row.payload as P,
      occurredAt: Number(row.occurred_at_ms),
    },
    token: row.fencing_token as string | null,
    until: Number(row.lease_until_ms),
    completed:
      row.completed_at_ms === null ? null : Number(row.completed_at_ms),
    received: Number(row.created_at_ms),
    reviewId: row.review_id as string | null,
    reviews: row.reviews as Entry<P>["reviews"],
  };
}
type Table = "absolute_webhook_inbox" | "absolute_delivery_outbox";
async function save<P>(
  table: Table,
  client: import("./transaction").SqlClient,
  row: Entry<P>,
) {
  await client.query(
    `UPDATE ${table} SET fencing_token=$4,lease_until_ms=$5,completed_at_ms=$6,review_id=$7,reviews=$8::jsonb WHERE ${whereKey}`,
    [
      ...parts(row.event),
      row.token,
      row.until || null,
      row.completed,
      row.reviewId,
      JSON.stringify(row.reviews),
    ],
  );
}
function postgresStore<P>(
  table: Table,
  runner: TransactionRunner,
): WebhookInboxStore<P> {
  return inbox<P>(
    {
      async locked(key, fn, insert, now) {
        const values = parts(key);
        return runner.transaction(async (client) => {
          const created =
            insert &&
            (await client.query(
              `INSERT INTO ${table}(provider,stream_id,event_id,occurred_at_ms,payload,created_at_ms)
 VALUES($1,$2,$3,$4,$5::jsonb,$6) ON CONFLICT(provider,stream_id,event_id) DO NOTHING RETURNING event_id`,
              [
                ...values,
                insert.occurredAt,
                JSON.stringify(insert.payload),
                now,
              ],
            ));
          const { rows } = await client.query(
            `SELECT * FROM ${table} WHERE ${whereKey} FOR UPDATE`,
            values,
          );
          if (!rows.length) throw Error("unknown webhook event");
          const row = decode<P>(rows[0]);
          const result = fn(row, !!created?.rows.length);
          await save(table, client, row);
          return result;
        });
      },
      batch: (review, now, limit, f, fn) =>
        runner.transaction(async (client) => {
          const { rows } = await client.query(
            `SELECT * FROM ${table}
 WHERE completed_at_ms IS NULL AND review_id IS ${review ? "NOT NULL" : "NULL"}
 AND (lease_until_ms IS NULL OR lease_until_ms<=$1)
 AND ($3::text IS NULL OR provider=$3) AND ($4::text IS NULL OR stream_id=$4)
 ORDER BY created_at_ms,provider,stream_id,event_id LIMIT $2 ${review ? "" : "FOR UPDATE SKIP LOCKED"}`,
            [now, limit, f.provider ?? null, f.streamId ?? null],
          );
          const result = [];
          for (const dbRow of rows) {
            const row = decode<P>(dbRow);
            result.push(fn(row));
            if (!review) await save(table, client, row);
          }
          return result;
        }),
      purge: (before, f) =>
        runner.transaction(async (client) => {
          const result = await client.query(
            `DELETE FROM ${table} WHERE completed_at_ms<$1 AND ($2::text IS NULL OR provider=$2) AND ($3::text IS NULL OR stream_id=$3) RETURNING event_id`,
            [before, f.provider ?? null, f.streamId ?? null],
          );
          return result.rows.length;
        }),
    },
    table === "absolute_webhook_inbox" ? "webhook-inbox" : "delivery-outbox",
  );
}

export function createPostgresWebhookInboxStore<P>(
  runner: TransactionRunner,
): WebhookInboxStore<P> {
  return postgresStore("absolute_webhook_inbox", runner);
}
/** The outbox uses a separate table so even unfiltered webhook workers cannot claim its rows. */
export const DELIVERY_OUTBOX_POSTGRES_SCHEMA =
  WEBHOOK_INBOX_POSTGRES_SCHEMA.replaceAll(
    "absolute_webhook_inbox",
    "absolute_delivery_outbox",
  );
export function createPostgresDeliveryOutboxStore<P>(
  runner: TransactionRunner,
): WebhookInboxStore<P> {
  return postgresStore("absolute_delivery_outbox", runner);
}
export async function drainWebhookInbox<P>(
  input: Filter & {
    handler: (event: WebhookInboxEvent<P>) => Promise<void> | void;
    limit?: number;
    leaseMs?: number;
    store: WebhookInboxStore<P>;
  },
) {
  const { store, handler, leaseMs, limit } = input;
  if (typeof handler !== "function") throw Error("provide a webhook handler");
  const claims = await store.claimPending({ ...filter(input), limit, leaseMs });
  const outcomes = await Promise.allSettled(
    claims.map(async ({ event, receivedAt, token }) => {
      await deliverWebhookClaim(
        store,
        { event, token, ...(receivedAt === undefined ? {} : { receivedAt }) },
        handler,
      );
    }),
  );
  const failure = outcomes.find((o) => o.status === "rejected");
  if (failure) throw failure.reason;
  return claims.length;
}

/** An event handled this long after the store received it is late. */
export const WEBHOOK_LATE_AFTER_MS = 10 * 60_000;

export async function deliverWebhookClaim<P>(
  store: WebhookInboxStore<P>,
  {
    event,
    receivedAt,
    token,
  }: { event: WebhookInboxEvent<P>; receivedAt?: number; token: string },
  handler: (event: WebhookInboxEvent<P>) => Promise<void> | void,
) {
  const { provider, streamId, eventId } = event;
  const key = { provider, streamId, eventId };
  if (receivedAt !== undefined && Number.isFinite(receivedAt)) {
    if (Date.now() - receivedAt > WEBHOOK_LATE_AFTER_MS)
      recordReliabilityProblem("lag", provider, "late");
    else recordReliabilitySuccess("lag", provider);
  }
  await store.markExecuting(key, token);
  try {
    await handler(event);
  } catch (error) {
    recordReliabilityFailure("handlers", provider, error);
    // Even if quarantine is unavailable, the durable execution marker blocks reclamation.
    await store.quarantine(key, token).catch(() => undefined);
    throw error;
  }
  recordReliabilitySuccess("handlers", provider);
  try {
    await store.complete(key, token);
  } catch (error) {
    // Even if quarantine is unavailable, the durable execution marker blocks reclamation.
    await store.quarantine(key, token).catch(() => undefined);
    throw error;
  }
}
