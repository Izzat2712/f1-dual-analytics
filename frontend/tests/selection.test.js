import assert from "node:assert/strict";
import test from "node:test";
import {
  changeSelection, hasSprint, readSelection, resolveRound, resolveSeason, resolveSession,
  validatePair, validateTelemetry, workspaceActivity, writeSelection,
} from "../src/app/selection.js";

const rome = { round: 1, session_schedule: [{ code: "practice_1", start_utc: "2026-03-06T01:00:00Z" }] };
const sprintRound = {
  round: 2,
  session_schedule: [
    { code: "practice_1", start_utc: "2026-03-13T01:00:00Z" },
    { code: "sprint", start_utc: "2026-03-14T01:00:00Z" },
  ],
};
const calendar = [rome, sprintRound];
const now = Date.parse("2026-03-14T00:00:00Z");
const linked = "?mode=engineering&workspace=telemetry&season=2026&round=2&session=sprint"
  + "&driverA=Max+Verstappen&driverB=Oscar+Piastri&speedDriver=Max+Verstappen&speedLap=12&rpmDriver=Oscar+Piastri";

test("links restore analytical context and independent comparisons without removing other parameters", () => {
  const selection = readSelection(linked);
  assert.equal(selection.workspaces.engineering, "telemetry");
  assert.equal(selection.season, 2026);
  assert.equal(selection.round, 2);
  assert.equal(selection.session, "sprint");
  assert.deepEqual(selection.h2h, { driverA: "Max Verstappen", driverB: "Oscar Piastri" });
  assert.deepEqual(selection.telemetry, {
    speed: { driver: "Max Verstappen", lap: "12" },
    rpm: { driver: "Oscar Piastri", lap: "fastest" },
  });
  const search = writeSelection("?campaign=f1&campaign=weekend&speedLap=99", selection);
  assert.deepEqual(new URLSearchParams(search).getAll("campaign"), ["f1", "weekend"]);
  assert.deepEqual(readSelection(search), selection);
});

test("URL parsing rejects malformed identifiers and duplicate comparison drivers", () => {
  const malformed = readSelection("?mode=unknown&workspace=positions&season=1e3&round=-2&session=qualifying&speedDriver=A&speedLap=2");
  assert.equal(malformed.mode, "casual");
  assert.equal(malformed.workspaces.casual, "championship");
  assert.equal(malformed.season, null);
  assert.equal(malformed.round, null);
  assert.equal(malformed.session, "race");
  assert.deepEqual(malformed.telemetry, {});
  const comparison = readSelection("?season=2025&round=5&driverA=A&driverB=A&rpmDriver=B&rpmLap=1.5&gearLap=4");
  assert.deepEqual(comparison.h2h, { driverA: "A", driverB: "" });
  assert.deepEqual(comparison.telemetry, { rpm: { driver: "B", lap: "fastest" } });
});

test("explicit valid season and round win over defaults and schedule detection", () => {
  assert.equal(resolveSeason(2025, [], true), null);
  assert.equal(resolveSeason(2025, [2025, 2026], false), 2025);
  assert.equal(resolveSeason(2020, [2025, 2026], false), 2026);
  assert.equal(resolveRound(1, calendar, undefined, false, now), 1);
  assert.equal(resolveRound(9, calendar, undefined, false, now), null);
  assert.equal(resolveRound(9, calendar, calendar, true, now), 2);
  assert.equal(resolveRound(null, calendar, calendar, true, now), 2);
  assert.equal(resolveRound(null, calendar, calendar, true, Date.parse("2026-03-01T00:00:00Z")), 1);
  assert.equal(resolveRound(9, [], [], true, now), null);
});

test("restored sprint waits for evidence and rejects an incompatible weekend", () => {
  assert.equal(resolveSession("sprint", false, false), null);
  assert.equal(resolveSession("sprint", hasSprint(null, sprintRound, null), false), "sprint");
  assert.equal(resolveSession("sprint", hasSprint(null, rome, null), true), "race");
  assert.equal(resolveSession("race", true, false), "race");
  assert.equal(hasSprint(null, null, { sprint_starting_grid: [{ position: 1 }] }), true);
});

test("navigation retains comparison state while context changes reset dependent choices", () => {
  const selection = readSelection(linked);
  const next = changeSelection(selection, { mode: "casual", workspaces: { ...selection.workspaces, casual: "weekend" } });
  assert.equal(next.workspaces.engineering, "telemetry");
  assert.strictEqual(next.h2h, selection.h2h);
  assert.strictEqual(next.telemetry, selection.telemetry);
  assert.equal(next.session, "sprint");
  for (const patch of [{ season: 2025 }, { round: 1 }, { session: "race" }]) {
    const changed = changeSelection(next, patch);
    assert.equal(changed.round, patch.season ? null : patch.round ?? 2);
    assert.equal(changed.session, "race");
    assert.deepEqual(changed.h2h, { driverA: "", driverB: "" });
    assert.deepEqual(changed.telemetry, {});
    const params = new URLSearchParams(writeSelection(linked, changed));
    assert.equal(params.has("driverA"), false);
    assert.equal(params.has("speedLap"), false);
  }
});

test("comparison validation uses the session roster and each telemetry driver's own laps", () => {
  const { h2h, telemetry } = readSelection(linked);
  assert.deepEqual(validatePair(h2h, ["Max Verstappen"]), { driverA: "Max Verstappen", driverB: "" });
  const fallback = { speed: { driver: "Max Verstappen", lap: "fastest" } };
  assert.deepEqual(validateTelemetry(telemetry, { drivers: [{ driver: "Max Verstappen", laps: [1] }] }),
    { selections: fallback, ready: fallback });
  assert.deepEqual(validateTelemetry(telemetry, { drivers: [
    { driver: "Max Verstappen", laps: [12] },
    { driver: "Oscar Piastri", laps: [2] },
  ] }), { selections: telemetry, ready: telemetry });
});

test("workspace activity only enables the corresponding analytical consumers", () => {
  const enabled = (mode, workspace) => Object.entries(workspaceActivity(mode, workspace))
    .filter(([, active]) => active).map(([name]) => name);
  assert.deepEqual(enabled("casual", "championship"), ["overview"]);
  assert.deepEqual(enabled("casual", "driver-form"), ["overview", "form"]);
  assert.deepEqual(enabled("casual", "weekend"), ["weekend"]);
  assert.deepEqual(enabled("engineering", "telemetry"), ["telemetry"]);
  assert.deepEqual(enabled("engineering", "quali-sim"), ["simulator"]);
  assert.deepEqual(enabled("casual", "telemetry"), []);
});
