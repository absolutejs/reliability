import { test, expect } from "bun:test";
import {
  toolFingerprint,
  createPostgresToolLedger,
  TOOL_LEDGER_SCHEMA_SQL,
} from "../src";
test("exact request binding preserves legacy AI key order and rejects lossy values", () => {
  expect(toolFingerprint("send", { z: 1, a: [null] })).toBe(
    '["send",{"a":[null],"z":1}]',
  );
  for (const value of [NaN, Infinity, undefined, new Date(), new Array(1)]) {
    expect(() => toolFingerprint("send", value)).toThrow();
  }
  expect(() => createPostgresToolLedger({} as never)).toThrow();
  expect(TOOL_LEDGER_SCHEMA_SQL).toContain("absolute_ai_tool_results");
});
test.skipIf(!process.env.RELIABILITY_TEST_PORT)(
  "read-only lookup cannot create a claim or redirect an existing one",
  async () => {
    const { SQL } = await import("bun");
    const db = new SQL(process.env.DATABASE_URL!);
    try {
      await db.unsafe(TOOL_LEDGER_SCHEMA_SQL).simple();
      const tenant = crypto.randomUUID(),
        account = "a",
        businessKey = "k",
        results = new Map<string, string>();
      const ledger = createPostgresToolLedger<string>({
        tenant,
        account,
        runner: {
          transaction: (fn) =>
            db.begin(async (tx) =>
              fn({
                query: async (q, a) => {
                  const rows = await tx.unsafe(q, [...(a ?? [])] as never);
                  return { rows, rowCount: rows.count };
                },
              }),
            ) as never,
        },
        results: {
          save: async (k, v) => {
            results.set(k, v);
          },
          load: async (k) => results.get(k)!,
        },
      });
      const req = { name: "send", businessKey, fingerprint: "first" };
      expect(await ledger.lookup(req)).toBeUndefined();
      await ledger.execute(
        {
          ...req,
          approval: {
            businessKey,
            tenant,
            account,
            authorizationId: "grant",
            expiresAt: Date.now() + 10000,
          },
        },
        async () => "done",
      );
      expect(await ledger.lookup(req)).toBe("done");
      await expect(
        ledger.lookup({ ...req, fingerprint: "second" }),
      ).rejects.toThrow();
    } finally {
      await db.close();
    }
  },
);
