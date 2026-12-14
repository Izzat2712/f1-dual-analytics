import React, { lazy, Suspense } from "react";
import H2H from "../h2h/H2H.jsx";
import Positions from "../positions/Positions.jsx";
import QualifyingSimulator from "../qualifying-simulator/QualifyingSimulator.jsx";
import TyreStrategy from "../tyre-strategy/TyreStrategy.jsx";

const RacePace = lazy(() => import("../race-pace/RacePace.jsx"));
const Telemetry = lazy(() => import("../telemetry/TelemetryWorkstation.jsx"));

export default function EngineeringPanel({ activity, roundNo, season, race, session, selection, setSelection }) {
  const contextKey = `${season}-${roundNo}-${session}`;
  const context = { roundNo, season, race, session };
  const sessionReady = Boolean(roundNo && session);

  function updateComparison(key, value) {
    setSelection(current => current[key] === selection[key] ? { ...current, [key]: value } : current);
  }

  return (
    <div hidden={selection.mode !== "engineering"}>
      <Positions active={activity.positions && sessionReady} {...context} />
      <TyreStrategy key={`tyres-${contextKey}`} active={activity.tyres && sessionReady} {...context} />
      {activity.racePace && sessionReady && (
        <Suspense fallback={<p role="status">Opening Race Pace…</p>}>
          <RacePace key={contextKey} {...context} />
        </Suspense>
      )}
      <H2H key={`h2h-${contextKey}`} active={activity.h2h && sessionReady} {...context}
        pair={selection.h2h} setPair={value => updateComparison("h2h", value)} />
      {activity.telemetry && sessionReady && (
        <Suspense fallback={<p role="status">Opening Telemetry…</p>}>
          <Telemetry key={contextKey} {...context}
            selections={selection.telemetry} setSelections={value => updateComparison("telemetry", value)} />
        </Suspense>
      )}
      <QualifyingSimulator active={activity.simulator} roundNo={roundNo} season={season} />
    </div>
  );
}
