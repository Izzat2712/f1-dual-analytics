const API_BASE = import.meta.env?.VITE_API_BASE || "http://localhost:8000";

export class ApiError extends Error {
  constructor(message, status = 0, detail) {
    super(message);
    this.name = "ApiError";
    this.status = status;
    this.detail = detail;
  }
}

async function request(url, signal) {
  let response;
  try {
    response = await fetch(url, { signal });
  } catch (error) {
    if (signal?.aborted || error.name === "AbortError") throw error;
    throw new ApiError("Unable to reach the server.");
  }

  let body;
  try {
    body = await response.json();
  } catch (error) {
    if (signal?.aborted || error.name === "AbortError") throw error;
    if (response.ok) throw new ApiError("Invalid server response.", response.status);
  }
  if (!response.ok) {
    const detail = body?.detail;
    const message = Array.isArray(detail) ? detail.map(item => item.msg).join(", ") : detail;
    throw new ApiError(typeof message === "string" && message || "Request failed (" + response.status + ").", response.status, detail);
  }
  if (!body || typeof body !== "object") throw new ApiError("Invalid server response.", response.status);
  return body;
}

export function getSeasons(signal) {
  return request(`${API_BASE}/api/casual/seasons`, signal);
}

export function getCasualOverview(season, signal) {
  return request(`${API_BASE}/api/casual/overview?season=${season}`, signal);
}

export function getRoundResults(roundNo, season, signal) {
  return request(`${API_BASE}/api/casual/results/${roundNo}?season=${season}`, signal);
}

export function getRoundsSummary(season, signal) {
  return request(`${API_BASE}/api/casual/rounds?season=${season}`, signal);
}

export function getSessionSchedule(season, signal) {
  return request(`${API_BASE}/api/casual/session-schedule?season=${season}`, signal);
}

export function getEngineeringPositions(roundNo, season, session = "race", signal) {
  return request(`${API_BASE}/api/engineering/positions/${roundNo}?season=${season}&session=${encodeURIComponent(session)}`, signal);
}

export function getEngineeringTyreStrategy(roundNo, season, session = "race", signal) {
  return request(`${API_BASE}/api/engineering/tyre-strategy/${roundNo}?season=${season}&session=${encodeURIComponent(session)}`, signal);
}

export function getEngineeringH2H(roundNo, season, driverA, driverB, session = "race", signal) {
  const query = new URLSearchParams({
    season: String(season),
    driver_a: String(driverA || ""),
    driver_b: String(driverB || ""),
    session: String(session || "race"),
  });
  return request(`${API_BASE}/api/engineering/h2h/${roundNo}?${query.toString()}`, signal);
}

export function getEngineeringTelemetryCatalog(roundNo, season, session = "race", signal) {
  return request(`${API_BASE}/api/engineering/telemetry/${roundNo}?season=${season}&session=${encodeURIComponent(session)}`, signal);
}

export function getEngineeringTelemetryTrace(roundNo, season, driver, lap = "fastest", session = "race", signal) {
  const query = new URLSearchParams({
    season: String(season),
    driver: String(driver || ""),
    lap: String(lap || "fastest"),
    session: String(session || "race"),
  });
  return request(`${API_BASE}/api/engineering/telemetry/${roundNo}/trace?${query.toString()}`, signal);
}

export function getEngineeringQualiSimulator(roundNo, season, simulations = 5000, chaos = 0, formBias = 0, signal) {
  const query = new URLSearchParams({
    season: String(season),
    simulations: String(simulations),
    chaos: String(chaos),
    form_bias: String(formBias),
  });
  return request(`${API_BASE}/api/engineering/quali-simulator/${roundNo}?${query.toString()}`, signal);
}
