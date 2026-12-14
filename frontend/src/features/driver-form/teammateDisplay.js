import { observation } from "../../shared/observations.js";

const REASONS = {
  different_constructor: "Different constructor",
  unresolved_identity: "Unresolved teammate identity",
  missing_result: "Result missing",
  missing_position: "Position missing",
  did_not_start: "DNS",
  did_not_qualify: "DNQ",
  disqualified: "DSQ",
  withdrawn: "Withdrawn",
  retired: "Retired",
  missing_finish_evidence: "Finish unconfirmed",
  missing_shared_qualifying: "Shared qualifying result unavailable",
  excluded_qualifying_result: "Qualifying result excluded",
  no_common_valid_segment: "No common timed segment",
};

export const teammateReason = reason => REASONS[reason] || reason;
export const teammatePairKey = pair => JSON.stringify(pair.drivers);

export function resolveTeammateSelection(data, constructorChoice, pairChoice) {
  const constructors = data?.constructors || [];
  const team = constructors.includes(constructorChoice) ? constructorChoice : constructors[0];
  const pairs = (data?.pairings || []).filter(pair => pair.constructor === team);
  const selected = team === constructorChoice && pairs.find(pair => teammatePairKey(pair) === pairChoice);
  return { constructors, team, pairs, pair: selected || pairs[0] };
}

export function teammatePoints(value) {
  const points = observation(value);
  return points === null ? "—" : String(points);
}

export function teammateResult(row) {
  if (!row) return "—";
  const position = observation(row.position);
  if (!row.reason) return position === null ? "—" : `P${position}`;
  const reason = teammateReason(row.reason);
  return row.reason === "missing_finish_evidence" && position !== null ? `P${position} (${reason.toLowerCase()})` : reason;
}
