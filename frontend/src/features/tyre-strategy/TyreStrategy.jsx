import React, { lazy, Suspense, useRef, useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { queries } from "../../shared/queries.js";
import { driverCode, formatMetricSeconds } from "../../shared/formatting.js";
import { formatObservation } from "../../shared/observations.js";
import { sourceLabel, tyreStintDetails } from "../../shared/attribution.js";
import { colorForCompound, tyreSessionKey } from "./tyreStrategyDisplay.js";

const TyrePerformance = lazy(() => import("./TyrePerformance.jsx"));
const PitStops = lazy(() => import("./PitStops.jsx"));

export default function TyreStrategy({ active, ...context }) {
  const [tab, setTab] = useState("strategy");
  const showPerformance = active && tab === "performance";
  const showPitStops = active && tab === "pit-stops";

  return (
    <section hidden={!active} aria-label="Tyre Strategy workspace">
      {active && (
        <div className="session-tabbar" role="group" aria-label="Tyre Strategy views" style={{ marginBottom: "0.6rem" }}>
          <button type="button" className={tab === "strategy" ? "active" : ""} aria-pressed={tab === "strategy"}
            onClick={() => setTab("strategy")}>Strategy</button>
          <button type="button" className={tab === "performance" ? "active" : ""} aria-pressed={tab === "performance"}
            onClick={() => setTab("performance")}>Performance</button>
          <button type="button" className={tab === "pit-stops" ? "active" : ""} aria-pressed={tab === "pit-stops"}
            onClick={() => setTab("pit-stops")}>Pit Stops</button>
        </div>
      )}
      <StrategyTimeline active={active && tab === "strategy"} {...context} />
      {showPerformance && (
        <Suspense fallback={<p role="status">Opening Tyre Performance…</p>}>
          <TyrePerformance key={tyreSessionKey(context)} {...context} />
        </Suspense>
      )}
      {showPitStops && (
        <Suspense fallback={<p role="status">Opening Pit Stops…</p>}>
          <PitStops key={tyreSessionKey(context)} active={showPitStops} {...context} />
        </Suspense>
      )}
    </section>
  );
}

function StrategyTimeline({ active, roundNo, season, session: tyreStrategySession }) {
  const [hoveredTyreStint, setHoveredTyreStint] = useState(null);
  const [selectedTyreStint, setSelectedTyreStint] = useState(null);
  const stintButton = useRef(null);

  const strategy = useQuery(queries.tyres(season, roundNo, tyreStrategySession, active));
  const tyreStrategyData = strategy.data;
  const tyreStrategyLoading = strategy.isLoading;
  const tyreStrategyError = strategy.error?.message;

  function closeStint() {
    setSelectedTyreStint(null);
    stintButton.current?.focus();
  }

  if (!active) return null;

  const totalLaps = Math.max(1, Number(tyreStrategyData?.total_laps || 0));
  const selectedDriver = tyreStrategyData?.drivers?.find(row => row.driver === selectedTyreStint?.driver);
  const selected = selectedDriver?.stints?.find(stint => stint.start_lap === selectedTyreStint?.stint.start_lap);
  const details = selected && tyreStintDetails(selected);
  const hasSolidTyreStrategyData = tyreStrategyData?.source !== "unavailable"
    && tyreStrategyData?.drivers?.some((driver) => driver.stints?.length);

  return (
    <div className="grid">
      <div className="card wide-card">
        <div className="positions-head">
          <div>
            <h3>Tyre Strategy</h3>
            <div className="small">Stint lengths are proportional to lap count. Select a stint for details.</div>
          </div>
          <div className="tyre-legend">
            {["SOFT", "MEDIUM", "HARD", "INTERMEDIATE", "WET", "UNKNOWN"].map((compound) => (
              <span key={compound}>
                <i style={{ background: colorForCompound(compound) }} />
                {compound}
              </span>
            ))}
          </div>
        </div>

        {tyreStrategyLoading ? <div className="small">Loading tyre strategy...</div> : null}
        {tyreStrategyError ? <div className="small">{tyreStrategyError}</div> : null}

        {!tyreStrategyLoading && !tyreStrategyError && hasSolidTyreStrategyData ? (
          <div className="tyre-grid">
            {(tyreStrategyData?.drivers || []).map((driverRow) => (
              <div className="tyre-row" key={driverRow.driver}>
                <div className="tyre-driver-label">P{driverRow.position} {driverCode(driverRow.driver)}</div>
                <div className="tyre-row-track">
                  {(driverRow.stints || []).map((stint) => {
                    const widthPct = Math.max(0.8, (Number(stint.laps_count || 0) / totalLaps) * 100);
                    const isActive = selectedTyreStint
                      && selectedTyreStint.driver === driverRow.driver
                      && selectedTyreStint.stint?.start_lap === stint.start_lap;
                    const isHovered = hoveredTyreStint
                      && hoveredTyreStint.driver === driverRow.driver
                      && hoveredTyreStint.stint?.start_lap === stint.start_lap;
                    return (
                      <button
                        key={`${driverRow.driver}-${stint.start_lap}`}
                        type="button"
                        className={`tyre-stint-segment ${isActive ? "active" : ""}`}
                        style={{ width: `${widthPct}%`, background: colorForCompound(stint.compound) }}
                        aria-label={`${driverRow.driver}, ${stint.compound}, laps ${stint.start_lap} to ${stint.end_lap}`}
                        aria-pressed={Boolean(isActive)}
                        title={`${stint.compound} (L${stint.start_lap}-L${stint.end_lap}, ${stint.laps_count} laps)`}
                        onMouseEnter={() => setHoveredTyreStint({ driver: driverRow.driver, position: driverRow.position, team: driverRow.team, stint })}
                        onMouseLeave={() => setHoveredTyreStint(null)}
                        onClick={event => {
                          stintButton.current = event.currentTarget;
                          setSelectedTyreStint({ driver: driverRow.driver, position: driverRow.position, team: driverRow.team, stint });
                        }}
                      >
                        <span>{stint.laps_count}</span>
                        {isHovered ? (
                          <div className="tyre-stint-tooltip">
                            {stint.compound} | L{stint.start_lap} to L{stint.end_lap} | {stint.laps_count} laps
                          </div>
                        ) : null}
                      </button>
                    );
                  })}
                </div>
              </div>
            ))}
          </div>
        ) : null}
        {!tyreStrategyLoading && !tyreStrategyError && !hasSolidTyreStrategyData ? (
          <div className="small">Stint data is unavailable for this session.</div>
        ) : null}

        {hasSolidTyreStrategyData ? (
          <p className="small">{tyreStrategyData.historical_revision
            ? `Stint observations from ${sourceLabel(tyreStrategyData.source)}. UNKNOWN marks gaps in compound coverage.`
            : tyreStrategyData.notes?.compound || `Stint observations from ${sourceLabel(tyreStrategyData.source)}.`}</p>
        ) : null}
      </div>

      {selected && hasSolidTyreStrategyData ? (
        <div className="tyre-stint-popup-backdrop" onClick={closeStint}>
          <div className="tyre-stint-popup-card" role="dialog" aria-labelledby="stint-detail-title"
            onClick={e => e.stopPropagation()} onKeyDown={e => { if (e.key === "Escape") closeStint(); }}>
            <button
              type="button"
              className="tyre-stint-popup-close"
              aria-label="Close stint detail"
              autoFocus
              onClick={closeStint}
            >
              X
            </button>
            <h3 id="stint-detail-title">Selected Stint Detail</h3>
            <div className="tyre-stint-detail">
              <p className="small"><strong>Driver:</strong> P{selectedDriver.position} {selectedDriver.driver}</p>
              <p className="small"><strong>Team:</strong> {selectedDriver.team || "-"}</p>
              <p className="small"><strong>Tyre compound:</strong> {details.compound}{details.compoundSource && ` (${details.compoundSource})`}</p>
              <p className="small"><strong>Stint range:</strong> L{selected.start_lap} to L{selected.end_lap}{details.boundary && ` · ${details.boundary}`}</p>
              {details.age && <p className="small"><strong>Tyre age:</strong> {details.age}</p>}
              {details.freshness && <p className="small"><strong>Tyre freshness:</strong> {details.freshness}</p>}
              {!!selectedDriver.pit_in_laps?.length && (
                <p className="small"><strong>Pit entry laps:</strong> {selectedDriver.pit_in_laps.join(", ")}</p>
              )}
              {!!selectedDriver.pit_out_laps?.length && (
                <p className="small"><strong>Pit exit laps:</strong> {selectedDriver.pit_out_laps.join(", ")}</p>
              )}
              <p className="small"><strong>Stint length:</strong> {selected.laps_count} laps</p>
              <p className="small"><strong>Fastest lap:</strong> {selected.fastest_lap || "-"}</p>
              <p className="small"><strong>Slowest lap:</strong> {selected.slowest_lap || "-"}</p>
              <p className="small"><strong>Average lap:</strong> {selected.avg_lap || "-"}</p>
              <p className="small"><strong>Consistency (std dev):</strong> {formatMetricSeconds(selected.consistency_s)}</p>
              <p className="small"><strong>Observed pace trend:</strong> {formatObservation(selected.pace_trend_s_per_lap ?? selected.degradation_s_per_lap, 4, " s/lap")}</p>
              <p className="small"><strong>Timed laps in stint:</strong> {selected.laps_timed ?? "-"}</p>
              <p className="small">{tyreStrategyData?.notes?.metrics || ""}</p>
            </div>
          </div>
        </div>
      ) : null}
    </div>
  );
}
