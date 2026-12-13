import { observation } from "../../shared/observations.js";

export function buildVisibleProgressionRows(rows, latestCompletedRound, keys) {
  const sourceRows = Array.isArray(rows) ? rows : [];
  const safeLatestRound = Number(latestCompletedRound);
  const filteredRows = sourceRows.filter((row) => {
    const round = Number(row?.round);
    return Number.isFinite(round) && round > 0 && round <= safeLatestRound;
  });

  return filteredRows.map((row) => {
    const nextRow = { round: Number(row.round) };
    for (const key of keys || []) {
      const value = observation(row?.[key]);
      nextRow[key] = Number.isFinite(value) ? value : null;
    }
    return nextRow;
  });
}

export function getProgressionAxisMax(rows, keys) {
  let maxValue = 0;
  for (const row of rows || []) {
    for (const key of keys || []) {
      const value = observation(row?.[key]);
      if (Number.isFinite(value)) {
        maxValue = Math.max(maxValue, value);
      }
    }
  }

  if (maxValue <= 0) return 5;
  if (maxValue <= 25) return 30;
  if (maxValue <= 50) return 60;
  if (maxValue <= 100) return Math.ceil(maxValue / 10) * 10;
  return Math.ceil(maxValue / 25) * 25;
}
