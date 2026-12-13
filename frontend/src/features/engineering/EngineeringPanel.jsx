import React from "react";
import H2H from "../h2h/H2H.jsx";
import Positions from "../positions/Positions.jsx";
import QualifyingSimulator from "../qualifying-simulator/QualifyingSimulator.jsx";
import Telemetry from "../telemetry/Telemetry.jsx";
import TyreStrategy from "../tyre-strategy/TyreStrategy.jsx";

export default function EngineeringPanel({ activity, roundNo, season, race, session, selection, setSelection }) {
  const contextKey = `${season}-${roundNo}-${session}`;
  const context = { roundNo, season, race, session };
  const sessionReady = Boolean(roundNo && session);

  function updateComparison(key, value) {
    setSelection(current => current[key] === selection[key] ? { ...current, [key]: value } : current);
  }

  return (
    <div hidden={selection.mode !== "engineering"}>
      <Positions key={`positions-${contextKey}`} active={activity.positions && sessionReady} {...context} />
      <TyreStrategy key={`tyres-${contextKey}`} active={activity.tyres && sessionReady} {...context} />
      <H2H key={`h2h-${contextKey}`} active={activity.h2h && sessionReady} {...context}
        pair={selection.h2h} setPair={value => updateComparison("h2h", value)} />
      <Telemetry active={activity.telemetry && sessionReady} {...context}
        selections={selection.telemetry} setSelections={value => updateComparison("telemetry", value)} />
      <QualifyingSimulator active={activity.simulator} roundNo={roundNo} season={season} />
    </div>
  );
}
