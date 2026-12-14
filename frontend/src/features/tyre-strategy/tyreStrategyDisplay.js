const colors = {
  SOFT: "#ef4444", MEDIUM: "#facc15", HARD: "#e5e7eb",
  INTERMEDIATE: "#22c55e", WET: "#3b82f6", UNKNOWN: "#64748b",
};
export const colorForCompound = compound => colors[String(compound || "").toUpperCase()] || colors.UNKNOWN;

export const tyreSessionKey = ({ season, roundNo, session }) => JSON.stringify([season, roundNo, session]);
