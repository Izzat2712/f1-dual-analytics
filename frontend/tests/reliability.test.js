import assert from "node:assert/strict";
import test from "node:test";
import { QueryObserver } from "@tanstack/react-query";
import { workspaceActivity } from "../src/app/selection.js";
import {
  buildProgression, filterObservations, formatRate, laneKey, prepareTimeline,
  reliabilityError, selectEntity, sortLeaderboard,
} from "../src/features/reliability/reliabilityDisplay.js";
import { createQueryClient, queries } from "../src/shared/queries.js";

const finish = { driver: "A", constructor: "Example Racing", power_unit: "Example", outcome: "finished", started: true };
const substitute = { ...finish, driver: "B", outcome: "unknown_retirement", status: "Retired" };
const moved = { ...finish, constructor: "Example Works", power_unit: null, outcome: "unknown", started: null };
const rounds = [
  { round: 2, race: "First recorded GP", entries: [finish] },
  { round: 3, race: "Next GP", entries: [substitute, moved] },
  { round: 5, race: "Awaiting results", entries: [] },
];
const constructors = [
  { name: "Example Racing", finish_rate: 0, observed_mechanical_rate: 0, retirements: 2 },
  { name: "Example Works", finish_rate: null, observed_mechanical_rate: null, retirements: 0 },
  { name: "Other Team", finish_rate: .75, observed_mechanical_rate: .1, retirements: 1 },
];
const data = { overall: { entries: 3 }, constructors, rounds };

test("reliability subscribes only on its Championship tab and keeps a season-only query", async t => {
  const fetch = t.mock.method(globalThis, "fetch", async () => Response.json(data));
  const client = createQueryClient();
  t.after(() => client.clear());
  const options = (mode, workspace, tab, season = 2025) =>
    queries.reliability(season, workspaceActivity(mode, workspace, "recent", tab).reliability);
  const standings = options("casual", "championship", "standings");
  const reliability = options("casual", "championship", "reliability");
  const observer = new QueryObserver(client, standings);
  t.after(observer.subscribe(() => {}));

  assert.equal(standings.subscribed, false);
  assert.equal(options("casual", "driver-form", "reliability").enabled, false);
  assert.equal(options("engineering", "championship", "reliability").enabled, false);
  assert.equal(workspaceActivity("casual", "championship").overview, true);
  assert.equal(workspaceActivity("casual", "championship", "recent", "reliability").overview, false);
  assert.equal(fetch.mock.callCount(), 0);
  observer.setOptions(reliability);
  await client.fetchQuery(reliability);
  assert.deepEqual(reliability.queryKey, ["reliability", 2025]);
  assert.match(fetch.mock.calls[0].arguments[0], /\/api\/casual\/reliability\?season=2025$/);

  const loaded = observer.getCurrentResult().data;
  const selected = selectEntity(loaded.constructors, "Example Works");
  assert.equal(prepareTimeline(loaded.rounds, "constructors", selected.name).events[1].entries[0].driver, "A");
  assert.equal(prepareTimeline(loaded.rounds, "drivers", "B").events[1].entries[0].constructor, "Example Racing");
  assert.equal(prepareTimeline(loaded.rounds, "power_units", "Example").events[1].entries[0].driver, "B");
  observer.setOptions(standings);
  observer.setOptions(reliability);
  assert.equal(fetch.mock.callCount(), 1);
  await client.fetchQuery(options("casual", "championship", "reliability", 2026));
  assert.equal(fetch.mock.callCount(), 2);
});

test("sorting preserves zero, null and the selected entity across sort changes", () => {
  const finishOrder = sortLeaderboard(constructors, "constructors", "finish_rate");
  assert.deepEqual(finishOrder.map(row => row.name), ["Other Team", "Example Racing", "Example Works"]);
  const retirements = sortLeaderboard(constructors, "constructors", "retirements");
  assert.equal(retirements[0].name, "Example Racing");
  assert.equal(selectEntity(retirements, finishOrder[0].name), finishOrder[0]);
  assert.equal(selectEntity(finishOrder, "Old Team"), finishOrder[0]);
  assert.deepEqual(sortLeaderboard(constructors, "constructors", "observed_mechanical_rate"), finishOrder);
  assert.equal(formatRate(0), "0.0%");
  assert.equal(formatRate(null), "—");
  assert.equal(selectEntity([{ name: null }], null).name, null);
});

test("timeline and progression use actual rounds and preserve missing observations and substitutions", () => {
  const { events, lanes } = prepareTimeline(rounds, "drivers", "A");
  assert.deepEqual(events.map(event => event.round), [2, 3, 5]);
  assert.equal(lanes.length, 2);
  assert.equal(events[0].byLane.get(laneKey(moved)), undefined);
  assert.equal(events[1].byLane.get(laneKey(finish)), undefined);
  assert.equal(events[1].byLane.get(laneKey(moved)).outcome, "unknown");
  assert.equal(events[2].byLane.size, 0);
  const team = prepareTimeline(rounds, "constructors", "Example Racing");
  assert.deepEqual(filterObservations(team.events[1].entries, "finished"), []);
  assert.deepEqual(filterObservations(team.events[1].entries, "unknown_retirement"), [substitute]);
  assert.deepEqual(buildProgression(team.events, null).map(point => [point.total, point.starts, point.observed]),
    [[0, 1, 1], [1, 2, 1], [1, 2, 0]]);
  assert.deepEqual(buildProgression(team.events, "finished").map(point => point.total), [1, 1, 1]);
});

test("an older server's 404 stays in the Reliability tab", async t => {
  const fetch = t.mock.method(globalThis, "fetch", async url => url.includes("/reliability?")
    ? Response.json({ detail: "Not Found" }, { status: 404 })
    : Response.json({ driver_standings: [{ driver: "A" }] }));
  const client = createQueryClient();
  t.after(() => client.clear());
  await assert.rejects(client.fetchQuery(queries.reliability(2025, true)), error =>
    error.status === 404 && reliabilityError(error) === "Reliability is unavailable on this server.");
  const overview = await client.fetchQuery(queries.overview(2025, true));
  assert.equal(overview.driver_standings[0].driver, "A");
  assert.equal(fetch.mock.callCount(), 2);
});
