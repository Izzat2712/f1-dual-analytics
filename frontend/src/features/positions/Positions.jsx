import React, { lazy, Suspense, useState, useMemo } from "react";
import { observation, formatObservation, hasPositionObservations } from "../../shared/observations.js";
import { positionsAttribution } from "../../shared/attribution.js";
import { driverCode } from "../../shared/formatting.js";
import { useQuery } from "@tanstack/react-query";
import { queries } from "../../shared/queries.js";
import { colorForDriver, colorForTeam } from "../../shared/chartColors.js";
import { CartesianGrid, Line, LineChart, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";
import { raceControlSessionKey } from "./raceControlDisplay.js";

const RaceControl = lazy(() => import("./RaceControl.jsx"));
const RaceGaps = lazy(() => import("./RaceGaps.jsx"));

function isClassifiedFinisherStatus(status) {
  const value = String(status || "").trim().toLowerCase();
  if (value === "finished") return true;
  if (value === "lapped") return true;
  if (value.startsWith("+")) return true;
  if (value.includes("lap") && /\d/.test(value)) return true;
  return false;
}

function mapRaceResultStatus(status) {
  const value = String(status || "").trim().toLowerCase();
  if (
    value.includes("did not start")
    || value === "dns"
    || value.includes("withdrawn")
    || value.includes("did not qualify")
    || value === "dnq"
  ) {
    return "dns";
  }
  if (value.includes("excluded") || value === "dsq" || value.includes("disqualified")) {
    return "disqualification";
  }
  if (isClassifiedFinisherStatus(value)) {
    return "finished";
  }
  return "retired";
}

function PositionTooltip({
  active,
  label,
  lapRowsByLap,
  driverColors,
  allDrivers,
  dnfDriversSet,
  completedLapsByDriver,
  lastSeenLapByDriver,
}) {
  const lap = observation(label);
  if (!active || lap === null) {
    return null;
  }
  const row = lapRowsByLap[lap];
  if (!row) {
    return null;
  }

  const items = (allDrivers || []).map((driver) => {
    const lastSeen = completedLapsByDriver?.[driver] ?? lastSeenLapByDriver?.[driver] ?? -1;
    if (dnfDriversSet?.has(driver) && lap > lastSeen) {
      return { driver, rankValue: 999, display: "(DNF)" };
    }
    const value = row[driver];
    if (Number.isFinite(value)) {
      return { driver, rankValue: Number(value), display: `P${value}` };
    }
    return { driver, rankValue: 1000, display: "-" };
  });

  const ordered = items.sort((a, b) => {
    if (a.rankValue !== b.rankValue) return a.rankValue - b.rankValue;
    return a.driver.localeCompare(b.driver);
  });

  return (
    <div className="position-tooltip">
      <div className="position-tooltip-title">Lap {lap}</div>
      <div className="position-tooltip-list">
        {ordered.map((item) => (
          <div key={item.driver} style={{ color: driverColors[item.driver] || "#d4d9e1" }}>
            {driverCode(item.driver)} : {item.display}
          </div>
        ))}
      </div>
    </div>
  );
}

export default function Positions({ active, ...context }) {
  const [tab, setTab] = useState("positions");
  const key = raceControlSessionKey(context);
  const showRaceControl = active && tab === "race-control";

  return (
    <section hidden={!active} aria-label="Positions workspace">
      {active && (
        <div className="session-tabbar" role="group" aria-label="Positions views" style={{ marginBottom: "0.6rem" }}>
          <button type="button" aria-pressed={tab === "positions"} className={tab === "positions" ? "active" : ""}
            onClick={() => setTab("positions")}>Positions</button>
          <button type="button" aria-pressed={tab === "race-control"} className={tab === "race-control" ? "active" : ""}
            onClick={() => setTab("race-control")}>Race Control</button>
          <button type="button" aria-pressed={tab === "race-gaps"} className={tab === "race-gaps" ? "active" : ""}
            onClick={() => setTab("race-gaps")}>Race Gaps</button>
        </div>
      )}
      <PositionCharts key={key} active={active && tab === "positions"} {...context} />
      {active && tab === "race-gaps" && (
        <Suspense fallback={<p role="status">Opening Race Gaps…</p>}>
          <RaceGaps key={key} {...context} />
        </Suspense>
      )}
      {showRaceControl && (
        <Suspense fallback={<p role="status">Opening Race Control…</p>}>
          <RaceControl key={key} {...context} />
        </Suspense>
      )}
    </section>
  );
}

function PositionCharts({ active, roundNo, season, race, session: positionsSession }) {
  const [positionsViewTab, setPositionsViewTab] = useState("lap_by_lap");
  const positions = useQuery(queries.positions(season, roundNo, positionsSession, active && positionsViewTab === "lap_by_lap"));
  const positionsData = positions.data;
  const positionsLoading = positions.isLoading;
  const positionsError = positions.error?.message;
  const [positionFilter, setPositionFilter] = useState(null);
  const selectedPositionDrivers = positionFilter ?? positionsData?.drivers?.map(row => row.driver) ?? [];

  const positionDriverTeamMap = useMemo(() => {
    const map = {};
    for (const result of race?.results || []) {
      map[result.driver] = result.team;
    }
    for (const item of positionsData?.drivers || []) {
      if (item.driver && item.team) {
        map[item.driver] = item.team;
      }
    }
    return map;
  }, [race, positionsData]);

  const positionDrivers = useMemo(
    () => (positionsData?.drivers || []).map((d) => d.driver),
    [positionsData]
  );

  const positionDriverColors = useMemo(() => {
    const map = {};
    for (const [idx, name] of positionDrivers.entries()) {
      map[name] = colorForDriver(name, positionDriverTeamMap, idx, season);
    }
    return map;
  }, [positionDrivers, positionDriverTeamMap]);

  const visiblePositionDrivers = useMemo(() => {
    if (!selectedPositionDrivers.length) return [];
    const selected = new Set(selectedPositionDrivers);
    return positionDrivers.filter((name) => selected.has(name));
  }, [positionDrivers, selectedPositionDrivers]);

  const lapRowsByLap = useMemo(() => {
    const map = {};
    for (const row of positionsData?.laps || []) {
      map[Number(row.lap)] = row;
    }
    return map;
  }, [positionsData]);

  const maxPositionValue = useMemo(() => {
    if (positionsData?.max_position) return positionsData.max_position;
    return Math.max(20, positionDrivers.length || 20);
  }, [positionsData, positionDrivers]);

  const positionTicks = useMemo(() => {
    const ticks = [1];
    for (let p = 5; p <= maxPositionValue; p += 5) {
      ticks.push(p);
    }
    if (maxPositionValue > 1 && !ticks.includes(maxPositionValue)) {
      ticks.push(maxPositionValue);
    }
    return ticks;
  }, [maxPositionValue]);

  const maxLapValue = useMemo(() => {
    const laps = positionsData?.laps || [];
    if (!laps.length) return 0;
    return laps.reduce((acc, row) => Math.max(acc, Number(row.lap) || 0), 0);
  }, [positionsData]);

  const minLapValue = useMemo(() => {
    const laps = positionsData?.laps || [];
    if (!laps.length) return 0;
    return laps.reduce((acc, row) => Math.min(acc, Number(row.lap) || 0), Number(laps[0].lap) || 0);
  }, [positionsData]);

  const dnfDriversSet = useMemo(() => new Set(positionsData?.dnf_drivers || []), [positionsData]);
  const completedLapsByDriver = useMemo(
    () => positionsData?.completed_laps_by_driver || {},
    [positionsData]
  );
  const hasSolidPositionsData = useMemo(() => hasPositionObservations(positionsData), [positionsData]);

  const lastSeenLapByDriver = useMemo(() => {
    const last = {};
    for (const row of positionsData?.laps || []) {
      const lap = Number(row.lap);
      for (const driver of positionDrivers) {
        if (Number.isFinite(row[driver])) {
          last[driver] = lap;
        }
      }
    }
    return last;
  }, [positionsData, positionDrivers]);

  const positionChartRows = useMemo(() => {
    return (positionsData?.laps || []).map((row) => {
      const nextRow = { ...row };
      const lap = Number(row?.lap);
      for (const driver of positionDrivers) {
        const completedLap = Number(completedLapsByDriver?.[driver] ?? lastSeenLapByDriver?.[driver] ?? -1);
        if (dnfDriversSet.has(driver) && Number.isFinite(lap) && lap > completedLap) {
          nextRow[driver] = null;
        }
      }
      return nextRow;
    });
  }, [positionsData, positionDrivers, dnfDriversSet, completedLapsByDriver, lastSeenLapByDriver]);

  const dashedDriversSet = useMemo(() => {
    const teamToDrivers = new Map();
    for (const driverName of positionDrivers) {
      const team = positionDriverTeamMap[driverName];
      if (!team) continue;
      if (!teamToDrivers.has(team)) {
        teamToDrivers.set(team, []);
      }
      teamToDrivers.get(team).push(driverName);
    }

    const set = new Set();
    for (const driversInTeam of teamToDrivers.values()) {
      const ordered = [...driversInTeam].sort((a, b) => a.localeCompare(b));
      // Pick one stable representative per team for dashed style.
      const pick = ordered[ordered.length - 1];
      if (pick) {
        set.add(pick);
      }
    }
    return set;
  }, [positionDrivers, positionDriverTeamMap]);

  const positionsSummaryRows = useMemo(() => {
    const rowsSource = positionsSession === "sprint" ? race?.sprint : race?.results;
    const rows = Array.isArray(rowsSource) ? [...rowsSource] : [];
    const sprintGridByDriver = {};
    if (positionsSession === "sprint") {
      for (const row of race?.sprint_starting_grid ?? race?.sprint_qualifying ?? []) {
        if (row?.driver) {
          sprintGridByDriver[row.driver] = observation(row.position);
        }
      }
    }
    rows.sort((a, b) => Number(a?.position || 999) - Number(b?.position || 999));
    return rows.map((row) => {
      const finishPosition = observation(row?.position);
      const startPosition = positionsSession === "sprint"
        ? observation(sprintGridByDriver[row?.driver])
        : observation(row?.grid);
      const hasPositions = Number.isFinite(finishPosition) && Number.isFinite(startPosition);
      const delta = hasPositions ? (startPosition - finishPosition) : null;
      let changeText = "-";
      if (hasPositions) {
        if (delta > 0) changeText = `\u2191 +${delta}`;
        else if (delta < 0) changeText = `\u2193 -${Math.abs(delta)}`;
        else changeText = `\u2192 0`;
      }
      return {
        ...row,
        finishPosition: Number.isFinite(finishPosition) ? finishPosition : null,
        startPosition: Number.isFinite(startPosition) ? startPosition : null,
        changeText,
        statusLabel: mapRaceResultStatus(
          positionsSession === "sprint" && !row?.status ? "finished" : row?.status
        ),
      };
    });
  }, [race, positionsSession]);

  const togglePositionDriver = (driverName) => {
    setPositionFilter((filter) => {
      const current = filter ?? positionDrivers;
      if (current.includes(driverName)) {
        return current.filter((item) => item !== driverName);
      }
      return [...current, driverName];
    });
  };

  const selectAllPositionDrivers = () => setPositionFilter(null);
  const clearAllPositionDrivers = () => setPositionFilter([]);

  const showPositionsLapByLapUi = positionsViewTab === "lap_by_lap" && !positionsLoading && !positionsError && hasSolidPositionsData;

  if (!active) return null;

  return (
    <div className="grid">
      <div className="card wide-card">
        <div className="positions-head">
          <div>
            <h3>Positions</h3>
            <div className="small">Switch between lap traces and the selected session?s classification.</div>
            <div className="session-tabbar" style={{ marginTop: "0.45rem" }}>
              <button
                type="button"
                aria-pressed={positionsViewTab === "lap_by_lap"}
                className={positionsViewTab === "lap_by_lap" ? "active" : ""}
                onClick={() => setPositionsViewTab("lap_by_lap")}
              >
                Lap-by-lap
              </button>
              <button
                type="button"
                aria-pressed={positionsViewTab === "summary"}
                className={positionsViewTab === "summary" ? "active" : ""}
                onClick={() => setPositionsViewTab("summary")}
              >
                Summary
              </button>
            </div>
          </div>
          {showPositionsLapByLapUi ? (
            <details className="position-selector">
              <summary>{visiblePositionDrivers.length ? `${visiblePositionDrivers.length} Drivers` : "No Drivers"}</summary>
              <div className="position-selector-menu">
                <div className="position-selector-actions">
                  <button type="button" onClick={selectAllPositionDrivers}>All</button>
                  <button type="button" onClick={clearAllPositionDrivers}>None</button>
                </div>
                <div className="position-selector-list">
                  {positionDrivers.map((name) => {
                    const checked = selectedPositionDrivers.includes(name);
                    return (
                      <label key={name}>
                        <input
                          type="checkbox"
                          aria-label={name}
                          checked={checked}
                          onChange={() => togglePositionDriver(name)}
                        />
                        <span style={{ color: positionDriverColors[name] || "#1d2c3f" }}>{driverCode(name)}</span>
                      </label>
                    );
                  })}
                </div>
              </div>
            </details>
          ) : null}
        </div>

        {positionsViewTab === "lap_by_lap" ? (
          <>
            {positionsLoading ? <div className="small">Loading lap positions...</div> : null}
            {positionsError ? <div className="small" role="alert">{positionsError}</div> : null}
            {hasSolidPositionsData && (
              <p className="small">{positionsAttribution(positionsData)}</p>
            )}
            {showPositionsLapByLapUi ? (
              <div style={{ width: "100%", height: "680px" }}>
                <ResponsiveContainer width="100%" height="100%">
                  <LineChart accessibilityLayer data={positionChartRows}>
                    <CartesianGrid strokeDasharray="3 3" />
                    <XAxis
                      dataKey="lap"
                      type="number"
                      allowDecimals={false}
                      domain={[minLapValue, maxLapValue || 1]}
                      tickCount={Math.min(14, Math.max(6, Math.floor((maxLapValue || 1) / 4)))}
                    />
                    <YAxis
                      type="number"
                      reversed
                      domain={[0.5, maxPositionValue + 0.5]}
                      ticks={positionTicks}
                      allowDecimals={false}
                      tickFormatter={(val) => `P${val}`}
                    />
                    <Tooltip
                      content={
                        <PositionTooltip
                          lapRowsByLap={lapRowsByLap}
                          driverColors={positionDriverColors}
                          allDrivers={positionDrivers}
                          dnfDriversSet={dnfDriversSet}
                          completedLapsByDriver={completedLapsByDriver}
                          lastSeenLapByDriver={lastSeenLapByDriver}
                        />
                      }
                    />
                    {visiblePositionDrivers.map((name) => (
                      <Line
                        key={name}
                        type="monotone"
                        dataKey={name}
                        stroke={positionDriverColors[name] || "#334155"}
                        strokeWidth={2}
                        strokeDasharray={dashedDriversSet.has(name) ? "6 4" : undefined}
                        dot={false}
                        connectNulls={false}
                        isAnimationActive={false}
                      />
                    ))}
                  </LineChart>
                </ResponsiveContainer>
              </div>
            ) : null}
            {!positionsLoading && !positionsError && !hasSolidPositionsData ? (
              <div className="small">No data.</div>
            ) : null}

            {showPositionsLapByLapUi ? (
              <div className="position-driver-legend">
                {visiblePositionDrivers.map((name) => (
                  <span key={name} className="h2h-line-legend-item" style={{ color: positionDriverColors[name] || "#dce7ff" }}>
                    <i
                      className={`h2h-line-legend-swatch${dashedDriversSet.has(name) ? " is-dashed" : ""}`}
                      style={{ "--legend-color": positionDriverColors[name] || "#334155" }}
                    />
                    {driverCode(name)}
                  </span>
                ))}
              </div>
            ) : null}
          </>
        ) : (
          <div className="table-scroll card-table-wrap">
            <table>
              <thead>
                <tr>
                  <th>Pos</th>
                  <th>Driver</th>
                  <th>Team</th>
                  <th>Time</th>
                  <th>Pts</th>
                  <th>Start</th>
                  <th>Change</th>
                  <th>Status</th>
                </tr>
              </thead>
              <tbody>
                {positionsSummaryRows.length ? positionsSummaryRows.map((row) => (
                  <tr key={`${row.driver}-${row.position}`}>
                    <td>{row.finishPosition ?? "-"}</td>
                    <td style={{ color: colorForTeam(row.team, "#dce7ff", race?.season || season) }}>{row.driver || "-"}</td>
                    <td>{row.team || "-"}</td>
                    <td>{row.time || "-"}</td>
                    <td>{formatObservation(row.points, 1)}</td>
                    <td>{row.startPosition ?? "-"}</td>
                    <td>{row.changeText}</td>
                    <td>
                      <span className={`status-pill status-${row.statusLabel}`}>{row.statusLabel}</span>
                    </td>
                  </tr>
                )) : (
                  <tr>
                    <td colSpan={8} className="small">No {positionsSession} results available.</td>
                  </tr>
                )}
              </tbody>
            </table>
          </div>
        )}
      </div>
    </div>
  );
}
