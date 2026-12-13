import React, { useState, useMemo, useEffect } from "react";
import { formatLapTimeSeconds, formatSignedDelta, formatMetricSeconds } from "../../shared/formatting.js";
import { useQuery } from "@tanstack/react-query";
import { queries } from "../../shared/queries.js";
import { validatePair } from "../../app/selection.js";
import { observation, formatObservation } from "../../shared/observations.js";
import { sectorAvailability, sourceLabel } from "../../shared/attribution.js";
import { colorForTeam } from "../../shared/chartColors.js";
import { CartesianGrid, Line, LineChart, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";
import InfoHint from "../../shared/InfoHint.jsx";

function H2HLapTimesTooltip({ active, label, payload, driverAName, driverBName, colorA, colorB }) {
  if (!active || !payload?.length) return null;
  const valueA = payload.find((item) => item?.dataKey === "driverA")?.value;
  const valueB = payload.find((item) => item?.dataKey === "driverB")?.value;

  return (
    <div className="position-tooltip">
      <div className="position-tooltip-title">Lap {label}</div>
      <div className="position-tooltip-list">
        <div style={{ color: colorA || "#d4d9e1" }}>
          {driverAName || "Driver A"}: {formatLapTimeSeconds(valueA)}
        </div>
        <div style={{ color: colorB || "#d4d9e1" }}>
          {driverBName || "Driver B"}: {formatLapTimeSeconds(valueB)}
        </div>
      </div>
    </div>
  );
}

export default function H2H({ active, roundNo, season, race, session: h2hSession, pair, setPair }) {
  const [h2hTab, setH2hTab] = useState("lap_times");
  const [selectedH2HLap, setSelectedH2HLap] = useState(null);
  const [trackLapSelectionA, setTrackLapSelectionA] = useState("fastest");
  const [trackLapSelectionB, setTrackLapSelectionB] = useState("fastest");
  const [selectedSectorIndex, setSelectedSectorIndex] = useState(1);

  const h2hDriverOptions = useMemo(() => {
    const rows = h2hSession === "sprint" ? race?.sprint : h2hSession === "race" ? race?.results : [];
    return (rows || []).map(row => row.driver).filter(Boolean);
  }, [h2hSession, race]);
  const { driverA: h2hDriverA, driverB: h2hDriverB } = validatePair(pair, h2hDriverOptions);
  const validPair = Boolean(h2hDriverA && h2hDriverB);

  useEffect(() => {
    if (h2hDriverOptions.length && (pair.driverA !== h2hDriverA || pair.driverB !== h2hDriverB)) {
      setPair({ driverA: h2hDriverA, driverB: h2hDriverB });
    }
  }, [h2hDriverOptions.length, pair, h2hDriverA, h2hDriverB, setPair]);

  useEffect(() => { setTrackLapSelectionA("fastest"); }, [h2hDriverA]);
  useEffect(() => { setTrackLapSelectionB("fastest"); }, [h2hDriverB]);
  useEffect(() => { setSelectedH2HLap(null); }, [h2hDriverA, h2hDriverB]);

  const comparison = useQuery(queries.h2h(season, roundNo, h2hSession, h2hDriverA, h2hDriverB, active && validPair));
  const h2hData = validPair ? comparison.data : undefined;
  const h2hLoading = comparison.isLoading;
  const h2hError = comparison.error?.message;

  useEffect(() => {
    const data = h2hData;
    if (!data) {
      if (!validPair || h2hDriverA === h2hDriverB) {
        setSelectedH2HLap(null);
        setSelectedSectorIndex(1);
      }
      return;
    }
    setSelectedSectorIndex(1);
    const commonLaps = data?.lap_times?.common_laps || [];
    const firstLap = commonLaps[0]?.lap;
    setSelectedH2HLap((current) => {
      const currentLap = Number(current);
      if (Number.isFinite(currentLap) && commonLaps.some((item) => Number(item?.lap) === currentLap)) {
        return currentLap;
      }
      return observation(firstLap);
    });
    const trackLapsA = data?.track_dominance?.driver_a?.laps || [];
    const trackLapsB = data?.track_dominance?.driver_b?.laps || [];
    setTrackLapSelectionA((current) => {
      const normalized = String(current || "").trim().toLowerCase();
      if (normalized === "fastest" || normalized === "slowest") return normalized;
      const lapValue = Number.parseInt(normalized, 10);
      return Number.isFinite(lapValue) && trackLapsA.some((item) => Number(item?.lap) === lapValue)
        ? String(lapValue)
        : "fastest";
    });
    setTrackLapSelectionB((current) => {
      const normalized = String(current || "").trim().toLowerCase();
      if (normalized === "fastest" || normalized === "slowest") return normalized;
      const lapValue = Number.parseInt(normalized, 10);
      return Number.isFinite(lapValue) && trackLapsB.some((item) => Number(item?.lap) === lapValue)
        ? String(lapValue)
        : "fastest";
    });
  }, [h2hData, validPair, h2hDriverA, h2hDriverB]);

  const h2hDriverInfoA = h2hData?.drivers?.driver_a || null;
  const h2hDriverInfoB = h2hData?.drivers?.driver_b || null;
  const h2hCommonLaps = h2hData?.lap_times?.common_laps || [];
  const h2hLapsA = h2hData?.track_dominance?.driver_a?.laps || [];
  const h2hLapsB = h2hData?.track_dominance?.driver_b?.laps || [];
  const h2hPaceA = h2hData?.lap_times?.pace?.driver_a || null;
  const h2hPaceB = h2hData?.lap_times?.pace?.driver_b || null;

  const h2hColorA = colorForTeam(h2hDriverInfoA?.team, "#e11d48", season);
  const h2hColorB = colorForTeam(h2hDriverInfoB?.team, "#2563eb", season);
  const h2hSameTeamComparison = Boolean(
    h2hDriverInfoA?.team
    && h2hDriverInfoB?.team
    && String(h2hDriverInfoA.team).trim().toLowerCase() === String(h2hDriverInfoB.team).trim().toLowerCase()
  );

  const h2hLapChartData = useMemo(
    () => h2hCommonLaps.map((item) => ({
      lap: Number(item.lap),
      driverA: observation(item.driver_a_lap_s),
      driverB: observation(item.driver_b_lap_s),
      delta: observation(item.delta_s),
    })),
    [h2hCommonLaps]
  );

  const h2hLapByNumber = useMemo(() => {
    const map = {};
    for (const row of h2hCommonLaps) {
      map[Number(row.lap)] = row;
    }
    return map;
  }, [h2hCommonLaps]);
  const sprintH2HUnavailable = h2hSession === "sprint"
    && !h2hLoading
    && !h2hError
    && h2hDriverA
    && h2hDriverB
    && h2hCommonLaps.length === 0;

  const selectedH2HRow = selectedH2HLap != null ? h2hLapByNumber[selectedH2HLap] : null;

  const trackLapMapA = useMemo(() => {
    const map = {};
    for (const row of h2hLapsA) {
      map[Number(row.lap)] = row;
    }
    return map;
  }, [h2hLapsA]);

  const trackLapMapB = useMemo(() => {
    const map = {};
    for (const row of h2hLapsB) {
      map[Number(row.lap)] = row;
    }
    return map;
  }, [h2hLapsB]);

  const fastestLapA = h2hData?.track_dominance?.driver_a?.fastest_lap || null;
  const slowestLapA = h2hData?.track_dominance?.driver_a?.slowest_lap || null;
  const fastestLapB = h2hData?.track_dominance?.driver_b?.fastest_lap || null;
  const slowestLapB = h2hData?.track_dominance?.driver_b?.slowest_lap || null;

  const resolveTrackLap = (selection, lapsMap, fastestLap, slowestLap) => {
    if (selection === "fastest") return lapsMap[Number(fastestLap?.lap)] || null;
    if (selection === "slowest") return lapsMap[Number(slowestLap?.lap)] || null;
    return lapsMap[Number(selection)] || null;
  };

  const selectedTrackLapA = resolveTrackLap(trackLapSelectionA, trackLapMapA, fastestLapA, slowestLapA);
  const selectedTrackLapB = resolveTrackLap(trackLapSelectionB, trackLapMapB, fastestLapB, slowestLapB);

  const sectorRows = useMemo(() => {
    const sectorsA = selectedTrackLapA?.sectors || [];
    const sectorsB = selectedTrackLapB?.sectors || [];
    const rows = [1, 2, 3].map((sector) => {
      const a = sectorsA.find((item) => Number(item?.sector) === sector) || {};
      const b = sectorsB.find((item) => Number(item?.sector) === sector) || {};
      const timeA = observation(a?.time_s);
      const timeB = observation(b?.time_s);
      const hasTimes = Number.isFinite(timeA) && Number.isFinite(timeB);
      const delta = hasTimes ? timeA - timeB : null;
      let winner = "none";
      if (hasTimes) {
        if (Math.abs(delta) < 0.0005) winner = "tie";
        else winner = delta < 0 ? "driver_a" : "driver_b";
      }
      return {
        sector,
        driverA: a,
        driverB: b,
        delta,
        winner,
      };
    });
    return rows;
  }, [selectedTrackLapA, selectedTrackLapB]);

  const selectedSectorRow = sectorRows.find((row) => row.sector === selectedSectorIndex) || sectorRows[0] || null;
  const available = sectorAvailability(h2hData?.track_dominance, selectedSectorRow);

  if (!active) return null;

  const timeA = observation(selectedTrackLapA?.lap_time_s);
  const timeB = observation(selectedTrackLapB?.lap_time_s);
  const trackDelta = timeA === null || timeB === null ? null : timeA - timeB;
  const trackDeltaWinner = !Number.isFinite(trackDelta)
    ? "-"
    : (trackDelta < 0 ? h2hDriverInfoA?.name : (trackDelta > 0 ? h2hDriverInfoB?.name : "Tie"));

  const lapOptionsA = [
    { value: "fastest", label: `Fastest (${fastestLapA?.lap ? `L${fastestLapA.lap}` : "-"})` },
    { value: "slowest", label: `Slowest (${slowestLapA?.lap ? `L${slowestLapA.lap}` : "-"})` },
    ...h2hLapsA.map((item) => ({ value: String(item.lap), label: `Lap ${item.lap}` })),
  ];
  const lapOptionsB = [
    { value: "fastest", label: `Fastest (${fastestLapB?.lap ? `L${fastestLapB.lap}` : "-"})` },
    { value: "slowest", label: `Slowest (${slowestLapB?.lap ? `L${slowestLapB.lap}` : "-"})` },
    ...h2hLapsB.map((item) => ({ value: String(item.lap), label: `Lap ${item.lap}` })),
  ];

  return (
    <div className="grid">
      <div className="card wide-card">
        <div className="positions-head">
          <div>
            <h3>Head to Head</h3>
            <div className="small">Compare two drivers lap-by-lap and by sector dominance.</div>
            <div className="session-tabbar" style={{ marginTop: "0.45rem" }}>
              <button type="button" aria-pressed={h2hTab === "lap_times"} className={h2hTab === "lap_times" ? "active" : ""} onClick={() => setH2hTab("lap_times")}>Lap Times</button>
              <button type="button" aria-pressed={h2hTab === "track_dominance"} className={h2hTab === "track_dominance" ? "active" : ""} onClick={() => setH2hTab("track_dominance")}>Track Dominance</button>
            </div>
          </div>
        </div>

        <div className="form-row" style={{ marginBottom: "0.5rem" }}>
          <label className="small" htmlFor="h2h-driver-a">Driver A</label>
          <select id="h2h-driver-a" value={h2hDriverA} onChange={e => setPair({ ...pair, driverA: e.target.value })}>
            <option value="">Select driver</option>
            {h2hDriverOptions.map((name) => <option key={name} value={name} disabled={name === h2hDriverB}>{name}</option>)}
          </select>
          {h2hTab === "track_dominance" ? (
            <>
              <label className="small" htmlFor="h2h-lap-a">Lap A</label>
              <select id="h2h-lap-a" disabled={!h2hLapsA.length} value={trackLapSelectionA} onChange={(e) => setTrackLapSelectionA(e.target.value)}>
                {lapOptionsA.map((option) => <option key={`a-${option.value}`} value={option.value}>{option.label}</option>)}
              </select>
            </>
          ) : null}
          <label className="small" htmlFor="h2h-driver-b">Driver B</label>
          <select id="h2h-driver-b" value={h2hDriverB} onChange={e => setPair({ ...pair, driverB: e.target.value })}>
            <option value="">Select driver</option>
            {h2hDriverOptions.map((name) => <option key={name} value={name} disabled={name === h2hDriverA}>{name}</option>)}
          </select>
          {h2hTab === "lap_times" ? (
            <>
              <label className="small" htmlFor="h2h-common-lap">Common lap</label>
              <select
                id="h2h-common-lap"
                disabled={!h2hCommonLaps.length}
                value={selectedH2HLap ?? ""}
                onChange={(e) => {
                  const lap = Number(e.target.value);
                  setSelectedH2HLap(Number.isFinite(lap) ? lap : null);
                }}
              >
                {!h2hCommonLaps.length && <option value="">Unavailable</option>}
                {h2hCommonLaps.map((row) => (
                  <option key={`lap-select-${row.lap}`} value={Number(row.lap)}>
                    Lap {row.lap}
                  </option>
                ))}
              </select>
            </>
          ) : null}
          {h2hTab === "track_dominance" ? (
            <>
              <label className="small" htmlFor="h2h-lap-b">Lap B</label>
              <select id="h2h-lap-b" disabled={!h2hLapsB.length} value={trackLapSelectionB} onChange={(e) => setTrackLapSelectionB(e.target.value)}>
                {lapOptionsB.map((option) => <option key={`b-${option.value}`} value={option.value}>{option.label}</option>)}
              </select>
            </>
          ) : null}
        </div>

        {h2hLoading ? <div className="small">Loading H2H...</div> : null}
        {h2hError ? <div className="small">{h2hError}</div> : null}
        {h2hData && h2hData.source !== "unavailable" && (
          <p className="small">{sourceLabel(h2hData.source)} lap timing.
            {available.timing ? " Sector times where available." : " Sector timing comparison unavailable."}
          </p>
        )}
        {!h2hDriverA || !h2hDriverB ? <div className="small">Please select Driver A and Driver B to load H2H data.</div> : null}
        {h2hData?.notes?.length ? <div className="small">{h2hData.notes.join(" ")}</div> : null}
        {h2hData && !h2hCommonLaps.length && !sprintH2HUnavailable && (
          <div className="small">No common laps available.</div>
        )}
        {sprintH2HUnavailable ? (
          <div className="small">Sprint lap timing is unavailable from the current source for this round, so lap-by-lap H2H and sector comparison cannot be shown yet.</div>
        ) : null}

        {!h2hLoading && !h2hError && h2hTab === "lap_times" ? (
          <div className="h2h-section">
            {selectedH2HRow ? (
              <div className="h2h-selected-lap-top card">
                <h3>Lap {selectedH2HRow.lap}</h3>
                <p className="small" style={{ color: h2hColorA }}>
                  {h2hDriverInfoA?.name || "Driver A"}: {selectedH2HRow.driver_a_lap || "-"}
                </p>
                <p className="small" style={{ color: h2hColorB }}>
                  {h2hDriverInfoB?.name || "Driver B"}: {selectedH2HRow.driver_b_lap || "-"}
                </p>
                <p className="small">
                  Delta ({h2hDriverInfoA?.name || "A"} - {h2hDriverInfoB?.name || "B"}): <strong>{formatSignedDelta(selectedH2HRow.delta_s)}</strong>
                </p>
              </div>
            ) : null}

            <div className="h2h-chart-wrap">
              <ResponsiveContainer width="100%" height={340}>
                <LineChart
                  accessibilityLayer
                  data={h2hLapChartData}
                  onClick={(state) => {
                    const lap = observation(state?.activeLabel);
                    if (Number.isFinite(lap)) setSelectedH2HLap(lap);
                  }}
                >
                  <CartesianGrid strokeDasharray="3 3" />
                  <XAxis dataKey="lap" />
                  <YAxis
                    domain={["auto", "auto"]}
                    width={84}
                    tickFormatter={(value) => formatLapTimeSeconds(value)}
                  />
                  <Tooltip
                    content={(
                      <H2HLapTimesTooltip
                        driverAName={h2hDriverInfoA?.name}
                        driverBName={h2hDriverInfoB?.name}
                        colorA={h2hColorA}
                        colorB={h2hColorB}
                      />
                    )}
                  />
                  <Line type="monotone" dataKey="driverA" stroke={h2hColorA} strokeWidth={2} dot={false} />
                  <Line
                    type="monotone"
                    dataKey="driverB"
                    stroke={h2hColorB}
                    strokeWidth={2}
                    strokeDasharray={h2hSameTeamComparison ? "6 4" : undefined}
                    dot={false}
                  />
                </LineChart>
              </ResponsiveContainer>
            </div>
            {h2hSameTeamComparison ? (
              <div className="h2h-line-legend small" aria-label="H2H same-team line style hint">
                <span className="h2h-line-legend-item">
                  <i className="h2h-line-legend-swatch" style={{ "--legend-color": h2hColorA }} />
                  {h2hDriverInfoA?.name || "Driver A"}
                </span>
                <span className="h2h-line-legend-item">
                  <i className="h2h-line-legend-swatch is-dashed" style={{ "--legend-color": h2hColorB }} />
                  {h2hDriverInfoB?.name || "Driver B"}
                </span>
              </div>
            ) : null}

            <div className="h2h-pace-grid">
              <div className="card">
                <div className="card-title-row">
                  <h3 style={{ color: h2hColorA }}>{h2hDriverInfoA?.name || "Driver A"} Pace</h3>
                  <InfoHint
                    label="About pace metrics"
                    content={(
                      <>
                        <strong>Median pace:</strong> middle lap time.
                        <br />
                        <strong>Consistency (IQR):</strong> spread of the middle 50% laps (lower = steadier).
                        <br />
                        <strong>Pace spread:</strong> slowest lap minus fastest lap (lower = tighter).
                      </>
                    )}
                  />
                </div>
                <p className="small">Median pace: <strong>{h2hPaceA?.median_pace || "-"}</strong></p>
                <p className="small">Fastest lap: <strong>{h2hPaceA?.fastest_lap || "-"}</strong></p>
                <p className="small">Slowest lap: <strong>{h2hPaceA?.slowest_lap || "-"}</strong></p>
                <p className="small">Consistency (IQR): <strong>{formatMetricSeconds(h2hPaceA?.consistency_iqr_s)}</strong></p>
                <p className="small">Pace spread: <strong>{formatMetricSeconds(h2hPaceA?.pace_spread_s)}</strong></p>
              </div>
              <div className="card">
                <div className="card-title-row">
                  <h3 style={{ color: h2hColorB }}>{h2hDriverInfoB?.name || "Driver B"} Pace</h3>
                  <InfoHint
                    label="About pace metrics"
                    content={(
                      <>
                        <strong>Median pace:</strong> middle lap time.
                        <br />
                        <strong>Consistency (IQR):</strong> spread of the middle 50% laps (lower = steadier).
                        <br />
                        <strong>Pace spread:</strong> slowest lap minus fastest lap (lower = tighter).
                      </>
                    )}
                  />
                </div>
                <p className="small">Median pace: <strong>{h2hPaceB?.median_pace || "-"}</strong></p>
                <p className="small">Fastest lap: <strong>{h2hPaceB?.fastest_lap || "-"}</strong></p>
                <p className="small">Slowest lap: <strong>{h2hPaceB?.slowest_lap || "-"}</strong></p>
                <p className="small">Consistency (IQR): <strong>{formatMetricSeconds(h2hPaceB?.consistency_iqr_s)}</strong></p>
                <p className="small">Pace spread: <strong>{formatMetricSeconds(h2hPaceB?.pace_spread_s)}</strong></p>
              </div>
            </div>
          </div>
        ) : null}

        {!h2hLoading && !h2hError && h2hTab === "track_dominance" ? (
          <div className="h2h-section">
            <p className="small">
              Lap delta ({h2hDriverInfoA?.name || "A"} - {h2hDriverInfoB?.name || "B"}): <strong>{formatSignedDelta(trackDelta)}</strong>
              {" "}in favor of <strong>{trackDeltaWinner}</strong>
            </p>

            <div className="h2h-track-layout">
              {sectorRows.map((row) => (
                <button
                  key={`sector-${row.sector}`}
                  type="button"
                  className={`h2h-sector-segment ${selectedSectorIndex === row.sector ? "active" : ""}`}
                  style={{
                    background: row.winner === "driver_a" ? h2hColorA : (row.winner === "driver_b" ? h2hColorB : "rgba(148, 163, 184, 0.4)"),
                  }}
                  onClick={() => setSelectedSectorIndex(row.sector)}
                >
                  S{row.sector}
                </button>
              ))}
            </div>

            {selectedSectorRow ? (
              <div className="h2h-sector-detail card">
                <h3>Sector {selectedSectorRow.sector} Dominance</h3>
                <p className="small">
                  Faster: <strong>{selectedSectorRow.winner === "driver_a"
                    ? (h2hDriverInfoA?.name || "Driver A")
                    : (selectedSectorRow.winner === "driver_b" ? (h2hDriverInfoB?.name || "Driver B") : "Tie / N/A")}</strong>
                </p>
                <p className="small">
                  Delta ({h2hDriverInfoA?.name || "A"} - {h2hDriverInfoB?.name || "B"}): <strong>{formatSignedDelta(selectedSectorRow.delta)}</strong>
                </p>
                <p className="small" style={{ color: h2hColorA }}>
                  {h2hDriverInfoA?.name || "Driver A"} | Time: {selectedSectorRow.driverA?.time || "-"} | Avg speed: {formatObservation(selectedSectorRow.driverA?.avg_speed_kph, 2, " km/h")} | Avg throttle: {formatObservation(selectedSectorRow.driverA?.avg_throttle_pct, 2, "%")} | Avg brake: {formatObservation(selectedSectorRow.driverA?.avg_brake_pct, 2, "%")}
                </p>
                <p className="small" style={{ color: h2hColorB }}>
                  {h2hDriverInfoB?.name || "Driver B"} | Time: {selectedSectorRow.driverB?.time || "-"} | Avg speed: {formatObservation(selectedSectorRow.driverB?.avg_speed_kph, 2, " km/h")} | Avg throttle: {formatObservation(selectedSectorRow.driverB?.avg_throttle_pct, 2, "%")} | Avg brake: {formatObservation(selectedSectorRow.driverB?.avg_brake_pct, 2, "%")}
                </p>
                {!available.carMetrics ? (
                  <p className="small">Car telemetry metrics are unavailable for the selected laps and sector.</p>
                ) : null}
              </div>
            ) : null}
          </div>
        ) : null}
      </div>
    </div>
  );
}
