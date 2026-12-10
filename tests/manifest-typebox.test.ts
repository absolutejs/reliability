import { describe, expect, test } from "bun:test";
import { Type } from "typebox";
import { Value } from "typebox/value";
import { manifest } from "../src/manifest";

describe("manifest schemas", () => {
  test("settings are a typebox 1.x object schema", () => {
    expect(Type.IsObject(manifest.settings)).toBe(true);
    expect(Value.Default(manifest.settings, {})).toEqual({});
  });

  test("declares no tools, so no tool input schema needs checking", () => {
    expect("tools" in manifest).toBe(false);
  });
});
