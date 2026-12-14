import { QueryClient } from "@tanstack/react-query";
import * as api from "../api.js";
import { hasPositionObservations } from "./observations.js";
import { INSIGHT_TABS, hasInsights } from "../features/race-pace/sessionInsightsDisplay.js";

const minute = 60_000;
const historicalAnalytics = new Set(["positions", "tyres", "tyre-performance", "h2h", "race-pace", "session-insights"]);

function freshness({ queryKey: [resource, season], state: { data } }) {
  if (!data) return 0;
  const pending = data.source === "unavailable"
    || (resource === "race-gaps" && data.diagnostics?.missing_resources?.length)
    || (resource === "results" && !data.results?.length)
    || (resource === "positions" && !hasPositionObservations(data))
    || (resource === "trace" && !data.samples?.length)
    || (resource === "catalog" && (!data.drivers?.length || data.drivers.some(row => !row.laps?.length)))
    || (resource === "tyres" && !data.drivers?.some(row => row.stints?.length))
    || (resource === "tyre-performance" && !data.performance?.availability?.pace)
    || (resource === "pit-stops" && (!data.stops?.length || data.diagnostics?.complete === false))
    || (resource === "h2h" && !data.lap_times?.common_laps?.length)
    || (resource === "race-pace" && !data.quality?.included)
    || (resource === "session-insights" && !hasInsights(data))
    || (resource === "overview" && !data.driver_standings?.length)
    || (resource === "teammates" && !data.pairings?.length)
    || (resource === "reliability" && !data.overall?.entries)
    || (["schedule", "rounds"].includes(resource) && !data.rounds?.length);
  if (pending) return 15_000;
  if ((historicalAnalytics.has(resource) || ["race-control", "pit-stops", "race-gaps"].includes(resource)) && season < new Date().getUTCFullYear()) return 5 * minute;
  if (season < new Date().getUTCFullYear()) return 60 * minute;
  if (resource === "seasons") return 15 * minute;
  return resource === "schedule" ? 5 * minute : minute;
}

export function createQueryClient() {
  return new QueryClient({
    defaultOptions: {
      queries: {
        staleTime: freshness,
        gcTime: 60 * minute,
        refetchOnWindowFocus: false,
        retry: (count, error) => count < 1 && (error.status === 0 || error.status >= 500),
      },
    },
  });
}

function query(queryKey, load, enabled = true) {
  const [resource, season, round, session] = queryKey;
  return {
    queryKey,
    queryFn: async ({ signal, client }) => {
      const data = await load(signal);
      if (historicalAnalytics.has(resource) && !signal.aborted && data?.historical_revision) {
        const current = client.getQueryCache().find({ queryKey, exact: true });
        if (current?.state.data?.historical_revision !== data.historical_revision) {
          // Existing sibling data will revalidate on its next activation.
          void client.invalidateQueries({
            predicate: query => {
              const [kind, year, roundNo, sessionKind] = query.queryKey;
              return query !== current && historicalAnalytics.has(kind)
                && year === season && roundNo === round && sessionKind === session
                && query.state.data && freshness(query) !== 15_000
                && query.state.data.historical_revision !== data.historical_revision;
            },
            refetchType: "none",
          });
        }
      }
      return data;
    },
    enabled,
    subscribed: enabled,
  };
}

export const queries = {
  seasons: () => query(["seasons"], api.getSeasons),
  overview: (season, active) => query(["overview", season], signal => api.getCasualOverview(season, signal), active && Boolean(season)),
  teammates: (season, active) => query(["teammates", season], signal => api.getSeasonTeammates(season, signal), active && Boolean(season)),
  reliability: (season, active) => query(["reliability", season], signal => api.getSeasonReliability(season, signal), active && Boolean(season)),
  rounds: season => query(["rounds", season], signal => api.getRoundsSummary(season, signal), Boolean(season)),
  schedule: season => query(["schedule", season], signal => api.getSessionSchedule(season, signal), Boolean(season)),
  results: (season, round) => query(["results", season, round],
    signal => api.getRoundResults(round, season, signal), Boolean(season && round)),
  positions: (season, round, session, active) => query(["positions", season, round, session],
    signal => api.getEngineeringPositions(round, season, session, signal), active && Boolean(round && session)),
  raceGaps: (season, round, session, active) => ({
    ...query(["race-gaps", season, round, session],
      signal => api.getEngineeringRaceGaps(round, season, session, signal), active && Boolean(season && round && session)),
    gcTime: 5 * minute,
  }),
  raceControl: (season, round, session, active) => query(["race-control", season, round, session],
    signal => api.getEngineeringRaceControl(round, season, session, signal), active && Boolean(season && round && session)),
  tyres: (season, round, session, active) => query(["tyres", season, round, session],
    signal => api.getEngineeringTyreStrategy(round, season, session, signal), active && Boolean(round && session)),
  tyrePerformance: (season, round, session, tab, policy = "timing_only", conditions = "") => {
    const filter = policy === "clean_stint" ? conditions : "";
    return query(["tyre-performance", season, round, session, policy, filter],
      signal => api.getEngineeringTyrePerformance(round, season, session, policy, filter, signal),
      tab === "performance" && Boolean(season && round && session));
  },
  pitStops: (season, round, session, active) => query(["pit-stops", season, round, session],
    signal => api.getEngineeringPitStops(round, season, session, signal), active && Boolean(season && round && session)),
  h2h: (season, round, session, a, b, active) => query(["h2h", season, round, session, a, b],
    signal => api.getEngineeringH2H(round, season, a, b, session, signal),
    active && Boolean(round && session && a && b && a !== b)),
  racePace: (season, round, session, active, policy = "timing_only", conditions = "") => {
    const filter = policy === "representative" ? conditions : "";
    return query(["race-pace", season, round, session, policy, filter],
      signal => api.getEngineeringRacePace(round, season, session, policy, filter, signal),
      active && Boolean(season && round && session));
  },
  sessionInsights: (season, round, session, tab, policy = "timing_only", conditions = "") => {
    const filter = policy === "representative" ? conditions : "";
    return query(["session-insights", season, round, session, policy, filter],
      signal => api.getEngineeringSessionInsights(round, season, session, policy, filter, signal),
      Object.hasOwn(INSIGHT_TABS, tab) && Boolean(season && round && session));
  },
  catalog: (season, round, session, active) => query(["catalog", season, round, session],
    signal => api.getEngineeringTelemetryCatalog(round, season, session, signal), active && Boolean(round && session)),
  telemetryComparison: (season, round, session, a, b, active) => ({
    ...query(["telemetry-compare", season, round, session, a?.driver, a?.lap, b?.driver, b?.lap],
      signal => api.getEngineeringTelemetryComparison(round, season, session, a, b, signal),
      Boolean(active && season && round && session && a?.driver && a?.lap && b?.driver && b?.lap)),
    staleTime: ({ state }) => state.data?.available ? 5 * minute : 15_000,
    gcTime: 5 * minute,
    placeholderData: undefined,
  }),
  trace: (season, round, session, driver, lap = "fastest") => query(
    ["trace", season, round, session, driver, String(lap), "analytical"],
    signal => api.getEngineeringTelemetryTrace(round, season, driver, lap, session, signal), Boolean(round && session && driver)),
  telemetrySpatial: (season, round, session, selection, active) => ({
    ...query(["trace", season, round, session, selection?.driver, String(selection?.lap), "spatial"],
      signal => api.getEngineeringTelemetrySpatial(round, season, selection.driver, selection.lap, session, signal),
      Boolean(active && season && round && session && selection?.driver && selection?.lap)),
    staleTime: ({ state }) => state.data?.available ? 5 * minute : 15_000,
    gcTime: 5 * minute,
    retry: false,
    refetchOnReconnect: false,
    placeholderData: undefined,
  }),
  telemetryChannels: (season, round, session, selection, active) => ({
    ...query(["trace", season, round, session, selection?.driver, String(selection?.lap), "channels"],
      signal => api.getEngineeringTelemetryChannels(round, season, selection.driver, selection.lap, session, signal),
      Boolean(active && season && round && session && selection?.driver && selection?.lap)),
    staleTime: ({ state }) => state.data?.available ? 5 * minute : 15_000,
    gcTime: 5 * minute,
    placeholderData: undefined,
  }),
  simulator: (season, round, { simulations, chaos, formBias }, active) => ({
    queryKey: ["simulator", season, round, simulations, chaos, formBias],
    queryFn: ({ signal }) => api.getEngineeringQualiSimulator(round, season, simulations, chaos / 100, formBias / 100, signal),
    enabled: false,
    subscribed: active,
    retry: false,
  }),
};
