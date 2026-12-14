import { isSprintWeekend } from "../shared/rounds.js";
import { getAutoRoundFromSchedule } from "../shared/sessionSchedule.js";

export const workspaces = {
  casual: [
    ["championship", "Championship"],
    ["weekend", "Race Weekend"],
    ["driver-form", "Driver Form"],
  ],
  engineering: [
    ["positions", "Positions"],
    ["tyre-strategy", "Tyre Strategy"],
    ["race-pace", "Race Pace"],
    ["h2h", "H2H"],
    ["telemetry", "Telemetry"],
    ["quali-sim", "Quali Sim"],
  ],
};

export const telemetryChannels = ["speed", "gear", "throttle", "brake", "rpm"];
const telemetrySelections = [...telemetryChannels, "compareA", "compareB"];
const FALLBACK_SEASON = 2026;

function positiveInteger(value) {
  const number = Number(value);
  return /^[1-9]\d*$/.test(value ?? "") && Number.isSafeInteger(number) ? number : null;
}

function driverName(value) {
  return value && value.length <= 100 && !/[\u0000-\u001f\u007f]/.test(value) ? value.trim() : "";
}

export function readSelection(search) {
  const params = new URLSearchParams(search);
  const mode = params.get("mode") === "engineering" ? "engineering" : "casual";
  const workspace = params.get("workspace");
  const season = positiveInteger(params.get("season"));
  const round = positiveInteger(params.get("round"));
  const linkedContext = season !== null && round !== null;
  const driverA = linkedContext ? driverName(params.get("driverA")) : "";
  const driverB = linkedContext ? driverName(params.get("driverB")) : "";
  const telemetry = {};
  if (linkedContext) {
    for (const channel of telemetrySelections) {
      const driver = driverName(params.get(`${channel}Driver`));
      const lap = positiveInteger(params.get(`${channel}Lap`));
      if (driver) telemetry[channel] = { driver, lap: lap ? String(lap) : "fastest" };
    }
  }
  return {
    mode,
    workspaces: {
      casual: workspaces.casual[0][0],
      engineering: workspaces.engineering[0][0],
      ...(workspaces[mode].some(([id]) => id === workspace) && { [mode]: workspace }),
    },
    season,
    round,
    session: params.get("session") === "sprint" ? "sprint" : "race",
    h2h: { driverA, driverB: driverB === driverA ? "" : driverB },
    telemetry,
  };
}

export function writeSelection(search, selection) {
  const params = new URLSearchParams(search);
  const entries = {
    mode: selection.mode,
    workspace: selection.workspaces[selection.mode],
    season: selection.season,
    round: selection.round,
    session: selection.round || selection.session === "sprint" ? selection.session : null,
    ...selection.h2h,
  };
  for (const channel of telemetrySelections) {
    const card = selection.telemetry[channel];
    entries[`${channel}Driver`] = card?.driver;
    entries[`${channel}Lap`] = card?.driver && positiveInteger(card.lap);
  }
  for (const [key, value] of Object.entries(entries)) {
    if (value) params.set(key, value);
    else params.delete(key);
  }
  return params.toString();
}

export function changeSelection(selection, patch) {
  const next = { ...selection, ...patch };
  if (next.season !== selection.season) next.round = patch.round ?? null;
  if (next.season !== selection.season || next.round !== selection.round) {
    next.session = "race";
  }
  if (next.season !== selection.season || next.round !== selection.round || next.session !== selection.session) {
    next.h2h = { driverA: "", driverB: "" };
    next.telemetry = {};
  }
  return next;
}

export function resolveSeason(requested, seasons, pending) {
  if (seasons.includes(requested)) return requested;
  if (seasons.length) return Math.max(...seasons);
  if (pending) return null;
  return requested >= 2021 && requested <= FALLBACK_SEASON ? requested : FALLBACK_SEASON;
}

export function resolveRound(selection, summaries, schedule, settled, now) {
  const options = new Set((summaries?.length ? summaries : schedule || []).map(row => Number(row.round)));
  if (options.has(selection)) return selection;
  if (!settled) return null;
  if (!options.size) return selection === null ? 1 : null;
  const automatic = getAutoRoundFromSchedule(schedule, now);
  return options.has(automatic) ? automatic : options.values().next().value;
}

export function hasSprint(summary, scheduled, race) {
  return Boolean(summary?.had_sprint || summary?.sprint_winner || isSprintWeekend(race)
    || [scheduled, race].some(round => round?.session_schedule?.some(({ code }) => code === "sprint")));
}

export function resolveSession(requested, sprintAvailable, checked) {
  if (requested === "race") return "race";
  if (sprintAvailable) return "sprint";
  return checked ? "race" : null;
}

export function validatePair(pair, drivers) {
  const driverA = drivers.includes(pair.driverA) ? pair.driverA : "";
  const driverB = pair.driverB !== driverA && drivers.includes(pair.driverB) ? pair.driverB : "";
  return { driverA, driverB };
}

export function validateTelemetry(selections, catalog) {
  const drivers = catalog?.source === "unavailable" ? [] : catalog?.drivers || [];
  const complete = drivers.length > 0 && drivers.every(row => row.laps?.length);
  const resolved = {};
  const ready = {};
  for (const [channel, selection] of Object.entries(selections)) {
    const driver = drivers.find(row => row.driver === selection.driver);
    if (driver?.laps?.length) {
      const lap = driver.laps.some(lap => String(lap) === selection.lap) ? selection.lap : "fastest";
      resolved[channel] = ready[channel] = { driver: driver.driver, lap };
    } else if (!complete) {
      resolved[channel] = selection;
    }
  }
  return { selections: resolved, ready };
}

export function workspaceActivity(mode, workspace, formTab = "recent", championshipTab = "standings") {
  const form = mode === "casual" && workspace === "driver-form";
  const teammates = form && formTab === "teammates";
  const championship = mode === "casual" && workspace === "championship";
  const reliability = championship && championshipTab === "reliability";
  return {
    overview: (championship && !reliability) || (form && !teammates),
    reliability,
    form,
    teammates,
    weekend: mode === "casual" && workspace === "weekend",
    positions: mode === "engineering" && workspace === "positions",
    tyres: mode === "engineering" && workspace === "tyre-strategy",
    racePace: mode === "engineering" && workspace === "race-pace",
    h2h: mode === "engineering" && workspace === "h2h",
    telemetry: mode === "engineering" && workspace === "telemetry",
    simulator: mode === "engineering" && workspace === "quali-sim",
  };
}
