import React, { useMemo, useState } from "react";
import { keepPreviousData, useQuery } from "@tanstack/react-query";
import SeasonDriverImage from "../driver-form/SeasonDriverImage.jsx";
import { teammateRaceNumber } from "../driver-form/teammateIdentity.js";
import { driverPhotoSlug } from "../../shared/IdentityImages.jsx";
import InfoHint from "../../shared/InfoHint.jsx";
import { colorForTeam } from "../../shared/chartColors.js";
import { queries } from "../../shared/queries.js";
import { sourceLabel } from "../../shared/attribution.js";
import { driverCode, formatLapTimeSeconds, formatMetricSeconds, formatSignedDelta } from "../../shared/formatting.js";
import TyrePerformanceChart from "./TyrePerformanceChart.jsx";
import {
  AXES, compareStints, coverageMessage, freshnessLabel, hasWindow,
  interruptionLabelsFor, selectionKey, stintKey, strategyDrivers, visibleStints,
} from "./tyrePerformanceDisplay.js";
import { colorForCompound } from "./tyreStrategyDisplay.js";
import "./tyrePerformance.css";

const initials = { SOFT: "S", MEDIUM: "M", HARD: "H", INTERMEDIATE: "I", WET: "W" };

function Compound({ compound }) {
  return <span aria-hidden="true" className="tp-tyre" style={{ "--compound": colorForCompound(compound) }}>
    {initials[compound] || "?"}
  </span>;
}

function CompoundSelector({ drivers, summaries, value, onChange }) {
  const compounds = [...new Set(drivers.flatMap(driver => driver.stints.map(stint => stint.compound)))];
  const summary = summaries?.find(row => row.compound === value);
  return (
    <section className="tp-panel">
      <div className="tp-header">
        <h3>Compounds</h3>
        <button type="button" aria-pressed={!value} onClick={() => onChange("")}>All compounds</button>
      </div>
      <div className="tp-compounds" role="group" aria-label="Filter by compound">
        {compounds.map(compound => {
          const stats = summaries?.find(row => row.compound === compound);
          return <button type="button" key={compound} aria-pressed={value === compound}
            onClick={() => onChange(compound === value ? "" : compound)}>
            <Compound compound={compound} />
            <strong>{compound}</strong>
            {stats && <small>{stats.stints} stints · {stats.included} eligible</small>}
          </button>;
        })}
      </div>
      {summary && <p className="small">Observed median {formatLapTimeSeconds(summary.median_pace_s)}
        {" · "}{summary.included} eligible laps across {summary.drivers} drivers</p>}
    </section>
  );
}

function Timeline({ drivers, selected, compound, totalLaps, onSelect, driverFilter, onFilter, allDrivers }) {
  const position = lap => `${100 * (lap - 0.5) / totalLaps}%`;
  return (
    <section className="tp-panel">
      <div className="tp-header">
        <h3>Strategy timeline</h3>
        <label>Driver
          <select value={driverFilter} onChange={event => onFilter(event.target.value)}>
            <option value="">All drivers</option>
            {allDrivers.map(driver => <option key={driver.driver}>{driver.driver}</option>)}
          </select>
        </label>
      </div>
      <div className="tp-timeline">
        <div className="tp-timeline-scale"><span>Lap 1</span><span>Lap {totalLaps}</span></div>
        {drivers.map(driver => (
          <div className="tp-timeline-row" key={driver.driver} data-selected={selected?.driver === driver}>
            <strong title={driver.driver}>{driverCode(driver.driver)}</strong>
            <div className="tp-track">
              {driver.stints.map(stint => {
                const key = selectionKey(driver.driver, stint);
                const boundary = stint.analysis?.boundary_source ?? stint.boundary_source;
                const gap = stint.analysis?.observed_stint === false;
                const label = `${driver.driver}, ${stint.compound}, laps ${stint.start_lap}–${stint.end_lap}${gap ? ", unverified stint coverage" : boundary ? `, ${boundary} bounds` : ""}`;
                const filtered = Boolean(compound && compound !== stint.compound);
                return <button key={key} type="button" className="tp-segment" title={label} aria-label={label}
                  aria-pressed={selected?.key === key} disabled={filtered}
                  data-derived={gap || boundary === "derived"}
                  style={{
                    left: `${100 * (stint.start_lap - 1) / totalLaps}%`,
                    width: `${100 * (stint.end_lap - stint.start_lap + 1) / totalLaps}%`,
                    "--compound": colorForCompound(stint.compound),
                  }} onClick={() => onSelect(driver, stint)}>
                  <span>{initials[stint.compound] || "?"}</span>
                </button>;
              })}
              {[["in", driver.pit_in_laps], ["out", driver.pit_out_laps]].flatMap(([kind, laps]) => laps
                .filter(lap => lap > 0 && lap <= totalLaps).map(lap => (
                  <span key={`${kind}-${lap}`} className={`tp-pit tp-pit-${kind}`} style={{ left: position(lap) }}
                    role="img" aria-label={`Pit ${kind}, lap ${lap}`} title={`Pit ${kind}, lap ${lap}`} />
                )))}
            </div>
          </div>
        ))}
      </div>
      {!selected && <p className="small">No stints match these filters.</p>}
      <div className="tp-caption">Striped = derived bounds or gaps · ◆ pit entry · ◇ pit exit</div>
    </section>
  );
}

function StintMetrics({ analysis }) {
  const trend = analysis?.trend;
  return (
    <dl className="tp-metrics">
      <div><dt>Median pace</dt><dd>{formatLapTimeSeconds(analysis?.summary?.median_pace_s)}</dd></div>
      <div><dt>Fastest lap</dt><dd>{formatLapTimeSeconds(analysis?.summary?.fastest_lap_s)}</dd></div>
      <div><dt>Pace IQR</dt><dd>{formatMetricSeconds(analysis?.summary?.consistency_iqr_s)}</dd></div>
      <div><dt>Eligible laps</dt><dd>{analysis ? `${analysis.included} / ${analysis.available}` : "—"}</dd></div>
      <div><dt>Observed trend</dt><dd>{Number.isFinite(trend?.slope_s_per_lap)
        ? `${formatSignedDelta(trend.slope_s_per_lap)}/${trend.axis === "tyre_age_laps" ? "age lap" : "stint lap"}` : "—"}</dd></div>
    </dl>
  );
}

function StintProfile({ driver, stint, season, intervals, compact = false }) {
  const analysis = stint.analysis;
  const number = teammateRaceNumber(driverPhotoSlug(driver.driver), season, driver.team);
  const interruptions = interruptionLabelsFor(analysis?.interruption_ids, intervals);
  return (
    <article className={`tp-profile ${compact ? "tp-profile-compact" : ""}`}
      style={{ "--team": colorForTeam(driver.team, "#94a3b8", season) }}>
      <div className="tp-identity">
        <SeasonDriverImage key={driver.driver} driver={driver.driver} season={season}
          constructor={driver.team} portraitOnly={compact} />
        <div className="tp-name">
          <small>{number != null && `#${number} · `}{driver.team}</small>
          <h3>{driver.driver}</h3>
          <div className="tp-stint-heading"><Compound compound={stint.compound} />
            <span>{stint.compound} · L{stint.start_lap}–{stint.end_lap} · {stint.laps_count} laps</span></div>
          {!compact && <p className="small">
            {analysis?.start_age_laps != null ? `Starting age ${analysis.start_age_laps} laps` : "Starting tyre age unavailable"}
            {" · "}{freshnessLabel(analysis?.fresh)}
            {analysis?.boundary_source === "derived" && " · Derived bounds"}
          </p>}
        </div>
      </div>
      <StintMetrics analysis={analysis} />
      {!compact && Boolean(interruptions.length) && <p className="tp-interruptions">Recorded in stint · {interruptions.join(" · ")}</p>}
    </article>
  );
}

function ComparisonSlot({ label, drivers, driver, stint, onDriver, onStint, season }) {
  return (
    <div className="tp-comparison-slot">
      <div className="tp-controls">
        <label>Driver {label}<select value={driver.driver} onChange={event => onDriver(event.target.value)}>
          {drivers.map(row => <option key={row.driver}>{row.driver}</option>)}
        </select></label>
        <label>Stint {label}<select value={stintKey(stint)} onChange={event => onStint(event.target.value)}>
          {driver.stints.map(row => <option key={stintKey(row)} value={stintKey(row)}>
            {row.compound} · L{row.start_lap}–{row.end_lap}</option>)}
        </select></label>
      </div>
      <StintProfile driver={driver} stint={stint} season={season} compact />
    </div>
  );
}

function Comparison({ drivers, selected, season, session, conditions }) {
  const [left, setLeft] = useState({});
  const [right, setRight] = useState({});
  const [method, setMethod] = useState("lap");
  const a = drivers.find(row => row.driver === left.driver) ?? selected?.driver ?? drivers[0];
  const b = drivers.find(row => row.driver === right.driver && row.driver !== a.driver)
    ?? drivers.find(row => row.driver !== a.driver);
  if (!b) return <p className="small">Two drivers with stint coverage are needed for comparison.</p>;
  const stintA = a.stints.find(stint => stintKey(stint) === left.stint)
    ?? (a === selected?.driver ? selected.stint : a.stints[0]);
  const stintB = b.stints.find(stint => stintKey(stint) === right.stint)
    ?? b.stints.find(stint => stint.compound === stintA.compound) ?? b.stints[0];
  const timed = stint => stint.analysis?.laps.some(lap => lap.included && hasWindow(lap));
  const concurrent = timed(stintA) && timed(stintB);
  const comparisonMethod = method === "concurrent" && !concurrent ? "" : method;
  const paired = comparisonMethod
    ? compareStints(stintA.analysis, stintB.analysis, comparisonMethod, conditions)
    : { matched: 0, median: null, message: "Concurrent timing is unavailable for this pair." };

  return (
    <section className="tp-panel">
      <div className="tp-header">
        <h3>Stint comparison</h3>
        <InfoHint label="Comparison methodology" content="Side-by-side summaries describe each stint. Paired differences use eligible laps on the same observed compound under compatible known conditions. Concurrent matching requires one-to-one overlap of driver timing windows." />
      </div>
      <div className="tp-comparison">
        <ComparisonSlot label="A" drivers={drivers} driver={a} stint={stintA} season={season}
          onDriver={driver => setLeft({ driver })} onStint={stint => setLeft({ driver: a.driver, stint })} />
        <ComparisonSlot label="B" drivers={drivers.filter(row => row !== a)} driver={b} stint={stintB} season={season}
          onDriver={driver => setRight({ driver })} onStint={stint => setRight({ driver: b.driver, stint })} />
      </div>
      <div className="tp-paired">
        <label>Match by<select value={comparisonMethod} onChange={event => setMethod(event.target.value)}>
          {!comparisonMethod && <option value="" disabled>Choose a matching method</option>}
          <option value="lap">{session === "sprint" ? "Sprint lap number" : "Race lap number"}</option>
          <option value="tyre_age_laps">{AXES.tyre_age_laps}</option>
          <option value="stint_lap">{AXES.stint_lap}</option>
          {concurrent && <option value="concurrent">Concurrent time</option>}
        </select></label>
        <div><strong>{paired.median == null ? "Descriptive comparison" : `${formatSignedDelta(paired.median)} median A − B`}</strong>
          <p className="small">{paired.matched} matched laps{paired.matched > 0 && " · Negative means A was faster"}{paired.message && ` · ${paired.message}`}</p></div>
      </div>
    </section>
  );
}

export default function TyrePerformance({ season, roundNo, session }) {
  const [policy, setPolicy] = useState("timing_only");
  const [conditions, setConditions] = useState("");
  const [compound, setCompound] = useState("");
  const [driverFilter, setDriverFilter] = useState("");
  const [selectedKey, setSelectedKey] = useState(null);
  const query = useQuery({
    ...queries.tyrePerformance(season, roundNo, session, "performance", policy, conditions),
    placeholderData: keepPreviousData,
  });
  const data = query.isPlaceholderData ? { ...query.data, performance: undefined } : query.data;
  const drivers = useMemo(() => strategyDrivers(data), [data]);
  const { rows, selected } = visibleStints(drivers, driverFilter, compound, selectedKey);
  const performance = data?.performance;
  const intervals = performance?.race_control?.interruptions;
  const coverage = data && !query.isPlaceholderData ? coverageMessage(data) : null;

  return (
    <div className="tp-workspace">
      <section className="tp-panel">
        <header className="tp-header">
          <div><h3>Tyre Performance Lab</h3>
            {data && <p className="small">{sourceLabel(data.source)}
              {performance && ` · ${performance.included} eligible · ${performance.excluded} excluded`}</p>}
          </div>
          <div className="tp-controls">
            <label>Lap policy<select value={policy} onChange={event => setPolicy(event.target.value)}>
              <option value="recorded">Recorded laps</option>
              <option value="timing_only">Timing Only</option>
              <option value="clean_stint">Clean Stint</option>
            </select></label>
            {policy === "clean_stint" && <label>Conditions<select value={conditions} onChange={event => setConditions(event.target.value)}>
              <option value="">Automatic</option><option value="dry">Dry</option><option value="wet">Wet</option>
            </select></label>}
            <InfoHint label="Lap eligibility methodology" content="Recorded requires usable timing. Timing Only also removes opening laps and known pit or interruption laps. Clean Stint requires verified track, tyre and lap evidence." />
          </div>
        </header>
        {(query.isLoading || query.isPlaceholderData) && <p role="status" className="small">Loading stint performance…</p>}
        {query.isError && <p role="alert" className="small">Tyre Performance could not be loaded.</p>}
        {coverage && <p className="small" role="status">{coverage}</p>}
      </section>
      {Boolean(drivers.length) && <>
        <CompoundSelector drivers={drivers} summaries={performance?.compounds} value={compound} onChange={setCompound} />
        <Timeline drivers={rows} allDrivers={drivers} selected={selected} compound={compound}
          totalLaps={Math.max(1, data.total_laps || 0, ...drivers.flatMap(row => row.stints.map(stint => stint.end_lap)))}
          driverFilter={driverFilter} onFilter={setDriverFilter} onSelect={(driver, stint) => setSelectedKey(selectionKey(driver.driver, stint))} />
        {selected && <>
          <StintProfile driver={selected.driver} stint={selected.stint} season={season} intervals={intervals} />
          <TyrePerformanceChart key={selected.key} selection={selected} intervals={intervals} session={session} />
        </>}
        <Comparison drivers={drivers} selected={selected} season={season} session={session} conditions={performance?.conditions} />
      </>}
    </div>
  );
}
