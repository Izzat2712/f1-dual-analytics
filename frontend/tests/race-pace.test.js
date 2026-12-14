import assert from "node:assert/strict";
import test from "node:test";
import { QueryObserver } from "@tanstack/react-query";
import { readSelection, workspaceActivity, writeSelection } from "../src/app/selection.js";
import { createQueryClient, queries } from "../src/shared/queries.js";
import {
  analysisStatus, compareLaps, formatSeconds, initialDrivers, lapRows, leaderboard, requestError, toggleDriver,
} from "../src/features/race-pace/racePaceDisplay.js";

// Illustrative observations for the offline dashboard contract.
const point = (lap, lap_time_s, included = true) => ({ lap, lap_time_s, included, reasons: [] });
const drivers = [
  { driver: "A", team: "Red", available: 3, included: 2, summary: { pace_rank: 1, consistency_rank: 2 },
    laps: [point(2, 90), point(4, 91, false), point(5, null, false), point(6, 93)] },
  { driver: "B", team: "Blue", available: 3, included: 3, summary: { pace_rank: 1, consistency_rank: 1 },
    laps: [point(2, 92), point(4, 90), point(6, 93)] },
  { driver: "C", team: "Red", available: 0, included: 0, summary: { pace_rank: null, consistency_rank: null }, laps: [] },
];

test("Nerd Race Pace deep link and active timing queries follow global context", async t => {
  const fetch = t.mock.method(globalThis, "fetch", async url => {
    const policy = new URL(url).searchParams.get("policy");
    return Response.json({ source: "openf1", policy, status: policy === "representative" ? "insufficient_coverage" : "ok",
      quality: { included: policy === "representative" ? 0 : 5 }, drivers });
  });
  const client = createQueryClient();
  t.after(() => client.clear());
  const selection = readSelection("?mode=engineering&workspace=race-pace&season=2025&round=2&session=sprint");
  assert.equal(selection.workspaces.engineering, "race-pace");
  assert.equal(readSelection(writeSelection("", selection)).session, "sprint");
  const off = queries.racePace(2025, 2, "race", workspaceActivity("engineering", "h2h").racePace);
  assert.equal(workspaceActivity("casual", "race-pace").racePace, false);
  assert.equal(queries.racePace(2025, 2, null, true).enabled, false);
  assert.equal(off.subscribed, false);
  const observer = new QueryObserver(client, off);
  t.after(observer.subscribe(() => {}));
  assert.equal(fetch.mock.callCount(), 0);
  const on = queries.racePace(2025, 2, "race", workspaceActivity("engineering", "race-pace").racePace);
  observer.setOptions(on);
  await client.fetchQuery(on);
  assert.match(fetch.mock.calls[0].arguments[0], /race-pace\/2\?season=2025&session=race&policy=timing_only$/);
  assert.ok(fetch.mock.calls[0].arguments[1].signal instanceof AbortSignal);
  const strict = queries.racePace(2026, 4, "sprint", true, "representative", "wet");
  observer.setOptions(strict);
  const data = await client.fetchQuery(strict);
  assert.match(fetch.mock.calls[1].arguments[0], /race-pace\/4\?season=2026&session=sprint&policy=representative&conditions=wet$/);
  assert.equal(data.policy, "representative");
  assert.match(analysisStatus(data), /insufficient evidence/);
  compareLaps(drivers[0], drivers[1]);
  leaderboard(drivers, "pace", "Red");
  assert.equal(fetch.mock.callCount(), 2);
});

test("freshness follows existing season rules, unavailable recovery and historical revision", async t => {
  const fetch = t.mock.method(globalThis, "fetch", async url => {
    const policy = new URL(url).searchParams.get("policy");
    if (policy === "recorded") return Response.json({ detail: "Not Found" }, { status: 404 });
    return Response.json({ source: "fastf1", historical_revision: "r2", quality: { included: 5 } });
  });
  const client = createQueryClient();
  t.after(() => client.clear());
  const stale = client.getDefaultOptions().queries.staleTime;
  const current = new Date().getUTCFullYear();
  const past = queries.racePace(current - 1, 1, "race", true);
  const strict = queries.racePace(current - 1, 1, "race", true, "representative", "dry");
  client.setQueryData(strict.queryKey, { historical_revision: "r1", quality: { included: 5 } });
  await client.fetchQuery(past);
  assert.equal(client.getQueryState(strict.queryKey).isInvalidated, true);
  assert.equal(stale(client.getQueryCache().find(past)), 300_000);
  assert.equal(stale({ queryKey: ["race-pace", current], state: { data: { quality: { included: 5 } } } }), 60_000);
  assert.equal(stale({ queryKey: past.queryKey, state: { data: { quality: { included: 0 } } } }), 15_000);
  await assert.rejects(client.fetchQuery(queries.racePace(current, 1, "race", true, "recorded")), error =>
    error.status === 404 && /unavailable on this backend/.test(requestError(error)));
  assert.equal(fetch.mock.callCount(), 2);
});

test("leaderboard preserves ranks and supports team and series selection", () => {
  assert.deepEqual(leaderboard(drivers, "pace").map(d => d.summary.pace_rank), [1, 1, null]);
  assert.deepEqual(leaderboard(drivers, "consistency").map(d => d.driver), ["B", "A", "C"]);
  assert.deepEqual(leaderboard(drivers, "pace", "Red").map(d => d.driver), ["A", "C"]);
  assert.deepEqual(initialDrivers(drivers), ["A", "B"]);
  assert.deepEqual(toggleDriver(["A", "B"], "A"), ["B"]);
  assert.deepEqual(toggleDriver(["A", "B"], "C"), ["A", "B", "C"]);
  assert.equal(formatSeconds(null), "—");
  assert.equal(formatSeconds(0, true), "0.000 s");
});

test("actual laps retain gaps, hidden exclusions, and null measurements", () => {
  const rows = lapRows(drivers.slice(0, 2), 2, 6, true);
  assert.deepEqual(rows.map(p => p.lap), [2, 3, 4, 5, 6]);
  assert.deepEqual(rows.map(p => p.included0), [90, null, null, null, 93]);
  assert.deepEqual(rows.map(p => p.excluded0), [null, null, 91, null, null]);
  const [hidden] = lapRows(drivers.slice(0, 2), 4, 4, false);
  assert.equal(hidden.excluded0, null);
  assert.equal(hidden.points[0].included, false);
});

test("pair comparison uses only mutually eligible laps and preserves zero and sign", () => {
  const pair = compareLaps(drivers[0], drivers[1]);
  assert.deepEqual(pair.laps, [{ lap: 2, a_s: 90, b_s: 92, delta_s: -2 }, { lap: 6, a_s: 93, b_s: 93, delta_s: 0 }]);
  assert.equal(pair.matched, 2);
  assert.equal(pair.median, -1);
  assert.equal(pair.mean, -1);
  assert.equal(compareLaps(drivers[1], drivers[0]).median, 1);
  assert.deepEqual(compareLaps(drivers[0], drivers[2]), { laps: [], matched: 0, median: null, mean: null });
});
