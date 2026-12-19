import {
  test,
  expect,
  afterAll,
  beforeAll,
  beforeEach,
  describe,
} from "bun:test";
import { Pool } from "pg";
import * as r from "../src";
const port = process.env.RELIABILITY_TEST_PORT;
const schema = "reliability_" + crypto.randomUUID().replaceAll("-", "");
const pool = new Pool({
  host: "127.0.0.1",
  port: Number(port),
  user: "postgres",
  database: "postgres",
  password: process.env.RELIABILITY_TEST_PASSWORD,
  options: "-c search_path=" + schema,
});
const runner = r.createPostgresTransactionRunner(pool as unknown as r.SqlPool);
const event = {
  provider: "one",
  streamId: "s",
  eventId: "e",
  payload: { a: 1, b: 2 },
  occurredAt: 1,
};
const input = {
  scope: { namespace: "n", key: "k" },
  fingerprint: "p",
  leaseMs: 10,
  now: 0,
};
if (port) {
  beforeAll(async () => {
    await pool.query("CREATE SCHEMA " + schema);
    await pool.query(
      r.IDEMPOTENT_OPERATION_POSTGRES_SCHEMA + r.WEBHOOK_INBOX_POSTGRES_SCHEMA,
    );
  });
  afterAll(async () => {
    try {
      await pool.query("DROP SCHEMA " + schema + " CASCADE");
    } finally {
      await pool.end();
    }
  });
  test("delivery outbox and webhook claims are isolated even without a filter", async () => {
    await pool.query(r.DELIVERY_OUTBOX_POSTGRES_SCHEMA);
    const outbox = r.createPostgresDeliveryOutboxStore(runner);
    const inbox = r.createPostgresWebhookInboxStore(runner);
    await outbox.enqueue(event);
    expect(await inbox.claimPending()).toHaveLength(0);
    expect(await outbox.claimPending()).toHaveLength(1);
  });
  test("migrate completed, released and leased legacy deliveries atomically", async () => {
    await runner.transaction(async (c) => {
      await c.query("DROP TABLE absolute_webhook_inbox");
      await c.query(`CREATE TABLE absolute_webhook_inbox(event_id text PRIMARY KEY,provider text NOT NULL,stream_id text NOT NULL,occurred_at_ms bigint NOT NULL,payload jsonb NOT NULL,fencing_token text,lease_until_ms bigint,completed_at_ms bigint,created_at_ms bigint NOT NULL);
 INSERT INTO absolute_webhook_inbox VALUES ('a','p','s',0,'{}',NULL,NULL,1,0),('b','p','s',0,'{}','old',10,NULL,0),('c','p','s',0,'{}',NULL,NULL,NULL,0);`);
      await c.query(r.WEBHOOK_INBOX_POSTGRES_MIGRATION_0_2);
    });
    const db = r.createPostgresWebhookInboxStore(runner);
    expect(await db.claimPending()).toHaveLength(0);
    expect(await db.listIndeterminate()).toHaveLength(2);
    expect(await db.purgeCompleted(2)).toBe(1);
  });
}
for (const postgres of port ? [false, true] : [false])
  describe(postgres ? "PostgreSQL" : "memory", () => {
    let store: r.WebhookInboxStore, ops: r.IdempotentOperationStore;
    beforeEach(async () => {
      if (postgres)
        await pool.query(
          "TRUNCATE absolute_webhook_inbox,absolute_idempotent_operations",
        );
      store = postgres
        ? r.createPostgresWebhookInboxStore(runner)
        : r.createMemoryWebhookInboxStore();
      ops = postgres
        ? r.createPostgresIdempotentOperationStore(runner)
        : r.createMemoryIdempotentOperationStore();
    });
    test("one winner per scope and immutable JSON payload", async () => {
      const claims = await Promise.all(
        Array.from({ length: 8 }, () => store.accept(event)),
      );
      expect(claims.filter((c) => c.token)).toHaveLength(1);
      expect(
        (await store.accept({ ...event, payload: { b: 2, a: 1 } })).token,
      ).toBeUndefined();
      await expect(
        store.accept({ ...event, payload: { a: 2 } }),
      ).rejects.toThrow("conflict");
      for (const alt of [{ provider: "two" }, { streamId: "two" }]) {
        const key = { ...event, ...alt };
        const claim = await store.accept(key);
        expect(claim.disposition).toBe("accepted");
        await expect(store.release(event, claim.token!)).rejects.toThrow();
      }
    });
    test("expiry before execution permits one owner, after execution requires review", async () => {
      const original = await store.accept(event, { now: 1, leaseMs: 9 });
      await expect(
        store.markExecuting(event, original.token!, 10),
      ).rejects.toThrow();
      const pending = await Promise.all([
        store.claimPending({ now: 10, leaseMs: 10 }),
        store.claimPending({ now: 10, leaseMs: 10 }),
      ]);
      expect(pending.flat()).toHaveLength(1);
      const { token } = pending.flat()[0];
      await expect(store.release(event, original.token!)).rejects.toThrow();
      await store.markExecuting(event, token, 11);
      await expect(store.release(event, token)).rejects.toThrow();
      expect(await store.listIndeterminate({ now: 19 })).toHaveLength(0);
      await expect(store.complete(event, token, 20)).rejects.toThrow();
      expect((await store.accept(event, { now: 20 })).disposition).toBe(
        "indeterminate",
      );
      expect(await store.claimPending({ now: 21 })).toHaveLength(0);
      const [row] = await store.listIndeterminate({ now: 21 });
      const review = {
        actor: "ops",
        reason: "verified no effect",
        decision: "replay" as const,
        reviewId: row.reviewId,
      };
      await expect(
        store.resolve(event, { ...review, reason: " " }, 21),
      ).rejects.toThrow();
      const decisions = await Promise.allSettled([
        store.resolve(event, review, 21),
        store.resolve(event, review, 21),
      ]);
      expect(decisions.filter((d) => d.status === "fulfilled")).toHaveLength(1);
      const [next] = await store.claimPending({ now: 22 });
      await store.markExecuting(event, next.token, 22);
      await store.quarantine(event, next.token);
      await expect(store.resolve(event, review, 23)).rejects.toThrow();
      const [again] = await store.listIndeterminate({ now: 24 });
      expect(again.reviews[0]).toMatchObject(review);
      await store.resolve(
        event,
        {
          ...review,
          reviewId: again.reviewId,
          decision: "confirm",
          reason: "provider confirms success",
        },
        25,
      );
      expect((await store.accept(event)).token).toBeUndefined();
      expect(await store.purgeCompleted(26)).toBe(1);
    });
    for (const fault of ["handler", "write", "ack"])
      test("drain fences " + fault + " failure", async () => {
        const first = await store.accept(event);
        await store.release(event, first.token!);
        let count = 0;
        const handler = () => {
          count++;
          if (fault === "handler") throw Error("uncertain");
        };
        const broken = {
          ...store,
          complete: async (...args: Parameters<typeof store.complete>) => {
            if (fault === "ack") await store.complete(...args);
            throw Error("uncertain");
          },
        };
        await expect(
          r.drainWebhookInbox({ handler, store: broken }),
        ).rejects.toThrow("uncertain");
        expect(await r.drainWebhookInbox({ handler, store })).toBe(0);
        expect(count).toBe(1);
        expect(await store.listIndeterminate()).toHaveLength(
          fault === "ack" ? 0 : 1,
        );
      });
    test("atomic intake and provider scoped workers and retention", async () => {
      const other = { ...event, provider: "two" };
      expect((await store.enqueue(event)).disposition).toBe("accepted");
      expect((await store.enqueue(event)).disposition).toBe("duplicate");
      await store.enqueue(other);
      await store.enqueue({ ...event, streamId: "b" });
      expect(
        await r.drainWebhookInbox({
          store,
          provider: "one",
          streamId: "s",
          handler: (e) => {
            expect(e.provider).toBe("one");
          },
        }),
      ).toBe(1);
      expect(
        await store.purgeCompleted(Date.now() + 1, { provider: "two" }),
      ).toBe(0);
      expect(
        await store.purgeCompleted(Date.now() + 1, { provider: "one" }),
      ).toBe(1);
      expect(await store.claimPending()).toHaveLength(2);
    });
    test("operation expiry and double execution", async () => {
      const claims = await Promise.all(
        Array.from({ length: 6 }, () => ops.begin(input)),
      );
      const winners = claims.filter((c) => c.disposition === "claimed");
      expect(winners).toHaveLength(1);
      const { operationId: id, token } = winners[0];
      await expect(ops.complete(id, token, {}, 1)).rejects.toThrow();
      await expect(ops.renew(id, token, 10, 10)).rejects.toThrow();
      await expect(ops.markExecuting(id, token, 10)).rejects.toThrow();
      const next = await ops.begin({ ...input, now: 11 });
      if (next.disposition !== "claimed") throw Error();
      await ops.markExecuting(id, next.token, 12);
      await expect(ops.markExecuting(id, next.token, 13)).rejects.toThrow();
      await expect(ops.complete(id, next.token, {}, 21)).rejects.toThrow();
      expect((await ops.begin({ ...input, now: 22 })).disposition).toBe(
        "indeterminate",
      );
    });
    test("invalid inputs", async () => {
      await expect(store.claimPending({ limit: 0 })).rejects.toThrow();
      await expect(
        store.accept(event, { leaseMs: Infinity }),
      ).rejects.toThrow();
      await expect(store.accept({ ...event, provider: "" })).rejects.toThrow();
      await expect(ops.begin({ ...input, leaseMs: 0 })).rejects.toThrow();
      await expect(
        ops.begin({ ...input, scope: { namespace: "", key: "k" } }),
      ).rejects.toThrow();
    });
  });
test("discard on failed rollback or ambiguous commit", async () => {
  for (const fail of ["ROLLBACK", "COMMIT", "tag"]) {
    let discarded = false;
    const db = r.createPostgresTransactionRunner({
      connect: async () => ({
        release: (d) => {
          discarded = !!d;
        },
        query: async (sql) => {
          if (sql === fail) throw Error("failed");
          return { rows: [], command: fail === "tag" ? "ROLLBACK" : sql };
        },
      }),
    });
    await expect(
      db.transaction(async () => {
        if (fail === "ROLLBACK") throw Error("original");
      }),
    ).rejects.toThrow(
      fail === "ROLLBACK"
        ? "original"
        : fail === "tag"
          ? "did not commit"
          : "failed",
    );
    expect(discarded).toBe(true);
  }
});
