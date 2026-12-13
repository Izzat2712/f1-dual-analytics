export function parseSessionTimestamp(startUtc) {
  const ts = Date.parse(String(startUtc || ""));
  return Number.isFinite(ts) ? ts : null;
}

export function getAutoRoundFromSchedule(scheduleRounds, nowMs) {
  const rounds = Array.isArray(scheduleRounds) ? scheduleRounds : [];
  const eligibleRounds = rounds
    .map((round) => {
      const fp1 = (round?.session_schedule || []).find((entry) => String(entry?.code || "") === "practice_1");
      const ts = parseSessionTimestamp(fp1?.start_utc);
      if (!Number.isFinite(ts)) return null;
      return {
        round: Number(round?.round || 0),
        fp1Ts: ts,
      };
    })
    .filter(Boolean)
    .sort((a, b) => a.round - b.round);

  const startedRounds = eligibleRounds.filter((round) => round.fp1Ts <= nowMs);
  if (startedRounds.length > 0) {
    return startedRounds[startedRounds.length - 1]?.round || 1;
  }
  return eligibleRounds[0]?.round || 1;
}
