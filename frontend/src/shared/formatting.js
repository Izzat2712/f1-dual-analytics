import { observation } from "./observations.js";

export function driverCode(driverName) {
  const parts = String(driverName || "").trim().split(/\s+/);
  const seed = parts.length ? parts[parts.length - 1] : driverName;
  return String(seed || "").slice(0, 3).toUpperCase();
}

export function formatLapTimeSeconds(seconds) {
  const value = observation(seconds);
  if (!Number.isFinite(value) || value <= 0) return "-";
  const mins = Math.floor(value / 60);
  const secs = value - (mins * 60);
  return `${mins}:${secs.toFixed(3).padStart(6, "0")}`;
}

export function formatMetricSeconds(seconds) {
  const value = observation(seconds);
  if (!Number.isFinite(value) || value < 0) return "-";
  return `${value.toFixed(3)}s`;
}

export function formatPercent(value, digits = 1) {
  const numeric = observation(value);
  if (!Number.isFinite(numeric)) return "-";
  return `${(numeric * 100).toFixed(digits)}%`;
}

export function formatExpectedPosition(value) {
  const numeric = observation(value);
  if (!Number.isFinite(numeric) || numeric <= 0) return "-";
  return numeric.toFixed(2);
}

export function formatSignedDelta(seconds) {
  const value = observation(seconds);
  if (!Number.isFinite(value)) return "-";
  if (Math.abs(value) < 0.0005) return "0.000s";
  const sign = value > 0 ? "+" : "-";
  return `${sign}${Math.abs(value).toFixed(3)}s`;
}
