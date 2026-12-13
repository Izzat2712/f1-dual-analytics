import assert from "node:assert/strict";
import test from "node:test";
import { buildVisibleProgressionRows, getProgressionAxisMax } from "../src/features/championship/progression.js";
import { formatLapTimeSeconds, formatMetricSeconds, formatSignedDelta } from "../src/shared/formatting.js";
import { getAutoRoundFromSchedule } from "../src/shared/sessionSchedule.js";

test("round selection advances at FP1 and falls back to the first eligible round", () => {
  const rounds = [
    { round: 5, session_schedule: [{ code: "practice_1", start_utc: "2026-05-01T10:00:00Z" }] },
    { round: 1, session_schedule: [{ code: "practice_1", start_utc: "unknown" }] },
    { round: 2, session_schedule: [{ code: "race", start_utc: "2026-03-01T10:00:00Z" }] },
    { round: 3, session_schedule: [{ code: "practice_1", start_utc: "2026-04-01T10:00:00Z" }] },
  ];
  const fifthRoundStart = Date.parse("2026-05-01T10:00:00Z");
  assert.equal(getAutoRoundFromSchedule(rounds, Date.parse("2026-01-01T00:00:00Z")), 3);
  assert.equal(getAutoRoundFromSchedule(rounds, fifthRoundStart - 1), 3);
  assert.equal(getAutoRoundFromSchedule(rounds, fifthRoundStart), 5);
  assert.equal(getAutoRoundFromSchedule(rounds.slice(1, 3), fifthRoundStart), 1);
});

test("progression retains gaps and measured zero and excludes future points", () => {
  const keys = ["Driver A", "Driver B"];
  const rows = buildVisibleProgressionRows([
    { round: "1", "Driver A": 0, "Driver B": "" },
    { round: 2, "Driver A": "25", "Driver B": null },
    { round: 3, "Driver A": 500, "Driver B": 125 },
  ], 2, keys);
  assert.deepEqual(rows, [
    { round: 1, "Driver A": 0, "Driver B": null },
    { round: 2, "Driver A": 25, "Driver B": null },
  ]);
  assert.equal(getProgressionAxisMax(rows, keys), 30);
  assert.equal(getProgressionAxisMax([], keys), 5);
});

test("shared time formatting preserves gaps, valid zero metrics and delta signs", () => {
  assert.equal(formatLapTimeSeconds(null), "-");
  assert.equal(formatLapTimeSeconds("64.125"), "1:04.125");
  assert.equal(formatMetricSeconds(0), "0.000s");
  assert.equal(formatMetricSeconds(-1), "-");
  assert.equal(formatSignedDelta(null), "-");
  assert.equal(formatSignedDelta(0.0004), "0.000s");
  assert.equal(formatSignedDelta(0.125), "+0.125s");
  assert.equal(formatSignedDelta(-0.125), "-0.125s");
});
