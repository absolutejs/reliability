import { beforeEach, describe, expect, test } from "bun:test";
import {
  clearReliabilityHealthLog,
  createReliabilityHealthChecks,
  type ReliabilityHealthCheckName,
} from "../src/health";
import {
  createMemoryIdempotentOperationStore,
  createMemoryWebhookInboxStore,
  createPostgresWebhookInboxStore,
  drainWebhookInbox,
  type TransactionRunner,
  type WebhookInboxStore,
} from "../src/index";

const MINUTE = 60_000;

const run = async (
  name: ReliabilityHealthCheckName,
  inboxes?: Record<string, WebhookInboxStore<unknown>>,
) => {
  const check = createReliabilityHealthChecks({
    graceMs: 0,
    ...(inboxes ? { inboxes } : {}),
  }).find((definition) => definition.name === name);
  if (!check) throw new Error(`no check ${name}`);
  return check.check();
};

const event = (eventId: string, occurredAt = Date.now()) => ({
  eventId,
  occurredAt,
  payload: { eventId },
  provider: "telnyx",
  streamId: "events",
});

const fails = async (attempt: () => Promise<unknown>) => {
  await attempt().then(
    () => {
      throw new Error("expected a failure");
    },
    () => undefined,
  );
};

beforeEach(() => clearReliabilityHealthLog());

describe("reliability_store", () => {
  const down: TransactionRunner = {
    transaction: async () => {
      throw Object.assign(new Error("connection refused"), { code: "08006" });
    },
  };

  test("a database that can't be reached fails after three in a row", async () => {
    const inbox = createPostgresWebhookInboxStore(down);
    for (const id of ["a", "b", "c"])
      await fails(() => inbox.enqueue(event(id)));
    const result = await run("reliability_store");
    expect(result.status).toBe("fail");
    expect(result.message).toContain("can't be reached");
  });

  test("the store's own answers never count", async () => {
    const inbox = createMemoryWebhookInboxStore();
    await inbox.enqueue(event("a"));
    const key = { eventId: "a", provider: "telnyx", streamId: "events" };
    for (let i = 0; i < 3; i += 1)
      await fails(() => inbox.complete(key, "someone-elses-token"));
    await fails(() => inbox.enqueue({ ...event("a"), payload: { other: 1 } }));
    expect((await run("reliability_store")).status).toBe("pass");
  });
});

describe("reliability_handlers", () => {
  test("a handler that keeps failing fails, and its events wait for review", async () => {
    const inbox = createMemoryWebhookInboxStore();
    for (const id of ["a", "b", "c"]) await inbox.enqueue(event(id));
    await fails(() =>
      drainWebhookInbox({
        handler: () => {
          throw new Error("handler broke");
        },
        store: inbox,
      }),
    );
    expect((await run("reliability_handlers")).status).toBe("fail");
    const review = await run("reliability_review", { telnyx: inbox });
    expect(review.status).toBe("fail");
    expect(review.message).toContain("3 events wait for review in telnyx");
  });

  test("handled events pass, and so does an empty review queue", async () => {
    const inbox = createMemoryWebhookInboxStore();
    await inbox.enqueue(event("a"));
    expect(await drainWebhookInbox({ handler: () => {}, store: inbox })).toBe(
      1,
    );
    expect((await run("reliability_handlers")).status).toBe("pass");
    expect((await run("reliability_review", { telnyx: inbox })).status).toBe(
      "pass",
    );
  });

  test("a reviewed event leaves the queue", async () => {
    const inbox = createMemoryWebhookInboxStore();
    await inbox.enqueue(event("a"));
    await fails(() =>
      drainWebhookInbox({
        handler: () => {
          throw new Error("handler broke");
        },
        store: inbox,
      }),
    );
    const [waiting] = await inbox.listIndeterminate();
    if (!waiting) throw new Error("expected an event to review");
    await inbox.resolve(
      { eventId: "a", provider: "telnyx", streamId: "events" },
      {
        actor: "ops",
        decision: "confirm",
        reason: "applied by hand",
        reviewId: waiting.reviewId,
      },
    );
    expect((await run("reliability_review", { telnyx: inbox })).status).toBe(
      "pass",
    );
  });

  test("the review check is left out without inboxes", () => {
    expect(
      createReliabilityHealthChecks().some(
        (check) => check.name === "reliability_review",
      ),
    ).toBe(false);
  });
});

describe("reliability_backlog", () => {
  test("events handled long after they arrived are late", async () => {
    const inbox = createMemoryWebhookInboxStore();
    const arrived = Date.now() - 11 * MINUTE;
    for (const id of ["a", "b", "c"]) await inbox.enqueue(event(id), arrived);
    await drainWebhookInbox({ handler: () => {}, store: inbox });
    const result = await run("reliability_backlog");
    expect(result.status).toBe("fail");
    expect(result.message).toContain("more than 10 min");
  });

  test("a provider's own late retry is not our backlog", async () => {
    const inbox = createMemoryWebhookInboxStore();
    // The provider says it happened an hour ago, but it just arrived.
    await inbox.enqueue(event("a", Date.now() - 60 * MINUTE));
    await drainWebhookInbox({ handler: () => {}, store: inbox });
    expect((await run("reliability_backlog")).status).toBe("pass");
  });
});

describe("reliability_operations", () => {
  test("an operation whose worker stopped mid-way warns", async () => {
    const store = createMemoryIdempotentOperationStore<string>();
    const scope = { key: "order-1", namespace: "payments" };
    const start = Date.now();
    const claim = await store.begin({
      fingerprint: "f",
      leaseMs: 1_000,
      now: start,
      scope,
    });
    if (claim.disposition !== "claimed") throw new Error("expected a claim");
    await store.markExecuting(claim.operationId, claim.token, start);
    const again = await store.begin({
      fingerprint: "f",
      leaseMs: 1_000,
      now: start + 5_000,
      scope,
    });
    expect(again.disposition).toBe("indeterminate");
    const result = await run("reliability_operations");
    expect(result.status).toBe("warn");
    expect(result.message).toContain("outcome is unknown");
  });
});
