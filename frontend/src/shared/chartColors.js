import { normalizeName } from "./normalizeName.js";

const TEAM_COLORS = {
  "McLaren": "#FF8700",
  "Red Bull": "#3671C6",
  "Ferrari": "#E8002D",
  // Use turquoise (secondary) for visibility over white background.
  "Mercedes": "#00A19B",
  "Aston Martin": "#00665E",
  "Williams": "#00A0DD",
  // Team primary is white in 2025; use navy secondary for chart visibility.
  "RB F1 Team": "#1634CB",
  // Team primary is white in 2025; use red secondary for chart visibility.
  "Haas F1 Team": "#E6002B",
  "Sauber": "#00E701",
  // Alpine is two-tone pink/blue; use electric blue for clarity.
  "Alpine F1 Team": "#0090FF",
};

const SEASON_TEAM_COLOR_OVERRIDES = {
  2026: {
    "Audi": "#FF2D00",
    "Cadillac": "#AAAAAD",
  },
};

const POWER_UNIT_COLORS = {
  "Mercedes": "#00A19B",
  "Ferrari": "#E8002D",
  "Honda": "#1D4ED8",
  "Honda RBPT": "#2563EB",
  "Red Bull Ford": "#1634CB",
  "Renault": "#D4A017",
  "Audi": "#6B7280",
};

const TEAM_COLOR_ALIASES = {
  "stake f1 team kick sauber": "Sauber",
  "kick sauber": "Sauber",
  "visa cash app rb": "RB F1 Team",
  "rb": "RB F1 Team",
  "alphatauri": "AlphaTauri",
};

export function colorForDriver(driverName, driverTeamMap, index, season) {
  const teamName = driverTeamMap[driverName];
  if (teamName) {
    const teamColor = colorForTeam(teamName, undefined, season);
    if (teamColor) return teamColor;
  }
  const fallbackHue = (index * 47) % 360;
  return `hsl(${fallbackHue} 70% 42%)`;
}

export function colorForTeam(teamName, fallback = "#d7263d", season) {
  const raw = String(teamName || "").trim();
  if (!raw) return fallback;
  const seasonOverrides = SEASON_TEAM_COLOR_OVERRIDES[Number(season)] || {};
  if (seasonOverrides[raw]) return seasonOverrides[raw];
  if (TEAM_COLORS[raw]) return TEAM_COLORS[raw];

  const normalized = normalizeName(raw);
  const alias = TEAM_COLOR_ALIASES[normalized];
  if (alias) {
    if (seasonOverrides[alias]) return seasonOverrides[alias];
    if (TEAM_COLORS[alias]) return TEAM_COLORS[alias];
  }

  return fallback;
}

export function colorForPowerUnit(powerUnitName, index) {
  const raw = String(powerUnitName || "").trim();
  if (!raw) {
    const fallbackHue = (index * 53) % 360;
    return `hsl(${fallbackHue} 70% 42%)`;
  }
  return POWER_UNIT_COLORS[raw] || `hsl(${(index * 53) % 360} 70% 42%)`;
}
