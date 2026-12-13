import { QueryClient } from "@tanstack/react-query";
import * as api from "../api.js";
import { hasPositionObservations } from "./observations.js";

const minute = 60_000;
const historicalAnalytics = new Set(["positions", "tyres", "h2h"]);

function freshness({ queryKey: [resource, season], state: { data } }) {
  if (!data) return 0;
  const pending = data.source === "unavailable"
    || (resource === "results" && !data.results?.length)
    || (resource === "positions" && !hasPositionObservations(data))
    || (resource === "trace" && !data.samples?.length)
    || (resource === "catalog" && (!data.drivers?.length || data.drivers.some(row => !row.laps?.length)))
    || (resource === "tyres" && !data.drivers?.some(row => row.stints?.length))
    || (resource === "h2h" && !data.lap_times?.common_laps?.length)
    || (resource === "overview" && !data.driver_standings?.length)
    || (["schedule", "rounds"].includes(resource) && !data.rounds?.length);
  if (pending) return 15_000;
  if (historicalAnalytics.has(resource) && season < new Date().getUTCFullYear()) return 5 * minute;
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
  rounds: season => query(["rounds", season], signal => api.getRoundsSummary(season, signal), Boolean(season)),
  schedule: season => query(["schedule", season], signal => api.getSessionSchedule(season, signal), Boolean(season)),
  results: (season, round) => query(["results", season, round],
    signal => api.getRoundResults(round, season, signal), Boolean(season && round)),
  positions: (season, round, session, active) => query(["positions", season, round, session],
    signal => api.getEngineeringPositions(round, season, session, signal), active && Boolean(round && session)),
  tyres: (season, round, session, active) => query(["tyres", season, round, session],
    signal => api.getEngineeringTyreStrategy(round, season, session, signal), active && Boolean(round && session)),
  h2h: (season, round, session, a, b, active) => query(["h2h", season, round, session, a, b],
    signal => api.getEngineeringH2H(round, season, a, b, session, signal),
    active && Boolean(round && session && a && b && a !== b)),
  catalog: (season, round, session, active) => query(["catalog", season, round, session],
    signal => api.getEngineeringTelemetryCatalog(round, season, session, signal), active && Boolean(round && session)),
  trace: (season, round, session, driver, lap = "fastest") => query(
    ["trace", season, round, session, driver, String(lap)],
    signal => api.getEngineeringTelemetryTrace(round, season, driver, lap, session, signal), Boolean(round && session && driver)),
  simulator: (season, round, { simulations, chaos, formBias }, active) => ({
    queryKey: ["simulator", season, round, simulations, chaos, formBias],
    queryFn: ({ signal }) => api.getEngineeringQualiSimulator(round, season, simulations, chaos / 100, formBias / 100, signal),
    enabled: false,
    subscribed: active,
    retry: false,
  }),
};
