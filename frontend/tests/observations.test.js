import assert from "node:assert/strict";
import test from "node:test";
import { formatObservation, observation } from "../src/shared/observations.js";

test("missing observations stay gaps in chart data and show a dash", () => {
  for (const value of [null, undefined, "", "  ", NaN, Infinity, false]) {
    assert.equal(observation(value), null);
    assert.equal(formatObservation(value, 2, "%"), "-");
  }
});

test("measured zero and signed values survive formatting", () => {
  assert.deepEqual([0, null, "0", -1].map(observation), [0, null, 0, -1]);
  assert.equal(formatObservation(0, 2, "%"), "0.00%");
  assert.equal(formatObservation(-1, 4, " s/lap"), "-1.0000 s/lap");
});
