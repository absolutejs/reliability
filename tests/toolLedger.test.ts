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
