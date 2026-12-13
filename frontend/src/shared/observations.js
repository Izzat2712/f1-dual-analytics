export function observation(value) {
  if (typeof value !== "number" && (typeof value !== "string" || !value.trim())) return null;
  const number = Number(value);
  return Number.isFinite(number) ? number : null;
}

export function formatObservation(value, digits = 2, unit = "") {
  const number = observation(value);
  return number === null ? "-" : `${number.toFixed(digits)}${unit}`;
}

export function hasPositionObservations(payload) {
  if (["unavailable", "synthetic"].includes(payload?.source)) return false;
  const drivers = new Set(payload?.drivers?.map(row => row?.driver).filter(Boolean));
  return Boolean(payload?.laps?.some(row => Number.isInteger(row?.lap) && row.lap > 0
    && Object.entries(row).some(([name, position]) =>
      name !== "lap" && drivers.has(name) && Number.isInteger(position) && position > 0)));
}
