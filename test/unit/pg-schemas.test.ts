// test/pg-schemas.ts: per-run schema names that global setup can recognise and clean up.
import { describe, expect, it } from "vitest";
import { checkSchemaName } from "../../src/storage/postgres/db.js";
import { newRunId, runStartedAt, TEST_RUN, testSchema } from "../pg-schemas.js";

describe("test schema names", () => {
  it("are valid schema names that carry their run, and are never the same twice", () => {
    const a = testSchema("contract");
    const b = testSchema("contract");
    expect(a).not.toBe(b);
    for (const s of [a, b]) {
      expect(checkSchemaName(s)).toBe(s);
      expect(s.startsWith(`cvt_${TEST_RUN}_contract_`)).toBe(true);
    }
  });

  it("tell when their run started, so that leftovers of old runs can be dropped", () => {
    const t = Date.UTC(2026, 5, 1, 12, 0, 0);
    const name = `cvt_${newRunId(t)}_race_3_1a2b`;
    expect(runStartedAt(name)).toBe(t);
    expect(runStartedAt("conveyor")).toBeUndefined();
    expect(runStartedAt("cvt_nonsense")).toBeUndefined();
  });
});
