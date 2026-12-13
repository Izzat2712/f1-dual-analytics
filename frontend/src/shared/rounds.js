export function isSprintWeekend(race) {
  return Boolean(
    race?.summary?.had_sprint
    || ((race?.sprint_starting_grid ?? race?.sprint_qualifying)?.length || 0) > 0
    || (race?.sprint?.length || 0) > 0
  );
}

export function isCompletedRoundSummary(summary) {
  if (!summary) return false;
  return Boolean(summary.winner || summary.fastest_lap_driver || summary.pole || summary.sprint_winner);
}
