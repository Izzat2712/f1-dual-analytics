import React, { useState, useMemo } from "react";
import { observation } from "../../shared/observations.js";
import { isCompletedRoundSummary } from "../../shared/rounds.js";
import { useQueries } from "@tanstack/react-query";
import { queries } from "../../shared/queries.js";
import { DriverAvatar } from "../../shared/IdentityImages.jsx";
import InfoHint from "../../shared/InfoHint.jsx";

function formatDriverFormMetric(value, digits = 1) {
  const numeric = observation(value);
  if (!Number.isFinite(numeric)) return "-";
  if (Math.abs(numeric - Math.round(numeric)) < 0.05) return String(Math.round(numeric));
  return numeric.toFixed(digits);
}

function getDriverFormResultDisplay(resultRow) {
  const position = observation(resultRow?.position);
  const status = String(resultRow?.status || resultRow?.time || "").trim().toUpperCase();
  if (status.includes("DNS")) return "DNS";
  if (status.includes("DSQ")) return "DSQ";
  if (status.includes("DNF") || status.includes("RETIRED")) return "DNF";
  return Number.isFinite(position) ? `P${position}` : "-";
}

function getDriverFormResultTone(resultRow) {
  const position = observation(resultRow?.position);
  const status = String(resultRow?.status || resultRow?.time || "").trim().toUpperCase();
  if (status.includes("DNS") || status.includes("DNF") || status.includes("RETIRED") || status.includes("DSQ")) {
    return "is-bad";
  }
  if (position === 1) return "is-win";
  if (position > 1 && position <= 3) return "is-podium";
  if (position > 3 && position <= 10) return "is-points";
  return "is-neutral";
}

function averageOf(values) {
  const numericValues = (values || []).filter((value) => Number.isFinite(value));
  if (!numericValues.length) return null;
  return numericValues.reduce((sum, value) => sum + value, 0) / numericValues.length;
}

const DRIVER_FORM_SLOT_COUNT = 6;

function getDriverFormTrend({ recentResults, wins, podiums, avgFinish, avgGain, totalPoints }) {
  const results = Array.isArray(recentResults) ? recentResults : [];
  if (totalPoints === null) return { label: "-", tone: "is-neutral" };
  const lastThree = results.slice(-3);
  const earlierWindow = results.slice(0, Math.max(0, results.length - 3));
  const lastThreePoints = lastThree.reduce((sum, entry) => sum + entry.points, 0);
  const earlierPoints = earlierWindow.reduce((sum, entry) => sum + entry.points, 0);
  const lastThreeAvgFinish = averageOf(lastThree.map((entry) => entry?.finishPosition));
  const earlierAvgFinish = averageOf(earlierWindow.map((entry) => entry?.finishPosition));
  const finishImprovement = Number.isFinite(earlierAvgFinish) && Number.isFinite(lastThreeAvgFinish)
    ? earlierAvgFinish - lastThreeAvgFinish
    : 0;
  const pointsImprovement = lastThreePoints - earlierPoints;
  const lastThreeWins = lastThree.filter((entry) => entry?.finishPosition === 1).length;
  const lastThreePodiums = lastThree.filter((entry) => Number.isFinite(entry?.finishPosition) && entry.finishPosition <= 3).length;
  const badLastThree = lastThree.filter((entry) => entry?.tone === "is-bad").length;
  const pointsFinishesLastThree = lastThree.filter((entry) => Number.isFinite(entry?.finishPosition) && entry.finishPosition <= 10).length;

  if (
    lastThreeWins >= 1
    || lastThreePodiums >= 2
    || (Number.isFinite(lastThreeAvgFinish) && lastThreeAvgFinish <= 4 && lastThreePoints >= 30)
  ) {
    return { label: "Hot", tone: "is-hot" };
  }

  if (
    badLastThree >= 2
    || (results.length >= 3 && lastThreePoints === 0)
    || (Number.isFinite(lastThreeAvgFinish) && lastThreeAvgFinish >= 12 && pointsImprovement <= 0)
  ) {
    return { label: "Struggling", tone: "is-struggling" };
  }

  if (
    finishImprovement >= 2
    || pointsImprovement >= 8
    || ((Number.isFinite(avgGain) && avgGain >= 2) && Number.isFinite(lastThreeAvgFinish) && lastThreeAvgFinish <= 8)
  ) {
    return { label: "Rising", tone: "is-rising" };
  }

  if (
    (lastThreePoints > 0 && badLastThree === 0)
    || pointsFinishesLastThree >= 2
    || totalPoints > 0
    || (Number.isFinite(avgFinish) && avgFinish <= 10)
    || wins > 0
    || podiums > 0
  ) {
    return { label: "Steady", tone: "is-steady" };
  }

  return { label: "Struggling", tone: "is-struggling" };
}

export default function DriverForm({ active, overview, season, roundsSummary, roundNo }) {
  const [slotOverrides, setSlotOverrides] = useState({});

  const driverFormRoundNumbers = useMemo(() => {
    return (roundsSummary || [])
      .filter((item) => isCompletedRoundSummary(item))
      .map((item) => Number(item?.round))
      .filter((value) => Number.isFinite(value) && value > 0)
      .sort((a, b) => a - b)
      .slice(-5);
  }, [roundsSummary]);

  const recent = useQueries({
    queries: active && season ? driverFormRoundNumbers.map(round => queries.results(season, round)) : [],
  });
  const driverFormRounds = recent.map(result => result.data).filter(data => data?.results?.length);
  const driverFormLoading = recent.some(result => result.isPending);
  const driverFormError = !driverFormRounds.length && recent.find(result => result.error)?.error.message;
  const partial = !driverFormLoading && driverFormRounds.length > 0 && driverFormRounds.length < recent.length;

  const driverFormRows = useMemo(() => {
    return (overview?.driver_standings || []).map((standing) => {
      const recentResults = driverFormRounds.map((roundItem) => {
        const resultRow = (roundItem?.results || []).find((entry) => entry?.driver === standing.driver);
        const qualifyingRow = (roundItem?.qualifying || []).find((entry) => entry?.driver === standing.driver);
        if (!resultRow) return null;

        const finishPosition = observation(resultRow?.position);
        const qualifyingPosition = observation(qualifyingRow?.position);
        const gain = Number.isFinite(finishPosition) && Number.isFinite(qualifyingPosition)
          ? qualifyingPosition - finishPosition
          : null;

        return {
          round: Number(roundItem?.round || roundItem?.summary?.round || 0),
          display: getDriverFormResultDisplay(resultRow),
          tone: getDriverFormResultTone(resultRow),
          finishPosition,
          gain,
          points: observation(resultRow?.points),
        };
      }).filter(Boolean);

      const finishedPositions = recentResults
        .map((entry) => entry.finishPosition)
        .filter((value) => Number.isFinite(value));
      const gainValues = recentResults
        .map((entry) => entry.gain)
        .filter((value) => Number.isFinite(value));
      const totalPoints = recentResults.length && recentResults.every((entry) => entry.points !== null)
        ? recentResults.reduce((sum, entry) => sum + entry.points, 0)
        : null;
      const wins = recentResults.filter((entry) => entry.finishPosition === 1).length;
      const podiums = recentResults.filter((entry) => Number.isFinite(entry.finishPosition) && entry.finishPosition <= 3).length;
      const avgFinish = finishedPositions.length
        ? finishedPositions.reduce((sum, value) => sum + value, 0) / finishedPositions.length
        : null;
      const avgGain = gainValues.length
        ? gainValues.reduce((sum, value) => sum + value, 0) / gainValues.length
        : null;
      const trend = getDriverFormTrend({ recentResults, wins, podiums, avgFinish, avgGain, totalPoints });

      return {
        driver: standing.driver,
        team: standing.team,
        standingPosition: standing.position,
        recentResults,
        totalPoints,
        wins,
        podiums,
        avgFinish,
        avgGain,
        trend,
      };
    });
  }, [driverFormRounds, overview]);

  const driverFormRowByDriver = useMemo(() => {
    const map = {};
    for (const row of driverFormRows) {
      if (row?.driver) {
        map[row.driver] = row;
      }
    }
    return map;
  }, [driverFormRows]);

  const driverFormDisplayRows = useMemo(() => {
    return Array.from({ length: DRIVER_FORM_SLOT_COUNT }, (_, slot) => {
      const row = driverFormRowByDriver[slotOverrides[slot]] || driverFormRows[slot] || driverFormRows[0];
      return { slot, driverName: row?.driver, row };
    });
  }, [slotOverrides, driverFormRowByDriver, driverFormRows]);

  const updateDriverFormSlot = (slotIndex, driverName) => {
    setSlotOverrides(current => ({ ...current, [slotIndex]: driverName }));
  };

  if (!active) return null;

  return (
    <div className="card driver-form-card">
      <div className="card-title-row">
        <div>
          <h3>Driver Form Tracker</h3>
          <div className="small">
            Defaults to the current top 6. Each card can be changed to any driver across the last {driverFormRoundNumbers.length || 0} completed rounds.
          </div>
        </div>
        <InfoHint
          label="How driver form is calculated"
          content="Recent form blends last-five race finishes, points scored, and positions gained from qualifying to the flag. This is a quick-read momentum card, not a predictive model."
        />
      </div>

      {partial && <div className="small">Some recent rounds are unavailable.</div>}
      {driverFormLoading ? (
        <div className="driver-form-empty">Loading recent form...</div>
      ) : driverFormError ? (
        <div className="driver-form-empty">{driverFormError}</div>
      ) : driverFormRows.length ? (
        <div className="driver-form-grid">
          {driverFormDisplayRows.map(({ slot, driverName, row }) => (
            <article key={`driver-form-slot-${slot}`} className="driver-form-item">
              <div className="driver-form-head">
                <div className="driver-form-identity">
                  {row ? (
                    <div className="driver-form-avatar">
                      <DriverAvatar
                        driverName={row.driver}
                        season={season}
                        roundNo={roundNo}
                      />
                    </div>
                  ) : null}
                  <div className="driver-form-main">
                    <div className="driver-form-name-row">
                      {row ? <span className="driver-form-standing">P{row.standingPosition}</span> : null}
                      <span className="driver-form-name">{row?.driver || driverName || "Select driver"}</span>
                    </div>
                    <div className="driver-form-selector-wrap">
                      <select
                        className="driver-form-selector"
                        aria-label={`Driver form slot ${slot + 1}`}
                        value={driverName || ""}
                        onChange={(e) => updateDriverFormSlot(slot, e.target.value)}
                      >
                        {(overview?.driver_standings || []).map((driver) => (
                          <option key={driver.driver} value={driver.driver}>
                            P{driver.position} - {driver.driver}
                          </option>
                        ))}
                      </select>
                    </div>
                    <div className="driver-form-meta-row">
                      <div className="small">{row?.team || "-"}</div>
                      {row ? <span className={`driver-form-badge ${row.trend.tone}`}>{row.trend.label}</span> : null}
                    </div>
                  </div>
                </div>
              </div>

              <div className={`driver-form-finishes ${row?.recentResults?.length === 5 ? "has-five-results" : ""}`}>
                {row?.recentResults?.length ? row.recentResults.map((entry) => (
                  <span
                    key={`${row.driver}-${entry.round}`}
                    className={`driver-form-finish-chip ${entry.tone}`}
                    title={`Round ${entry.round}: ${entry.display}`}
                  >
                    {entry.display}
                  </span>
                )) : (
                  <span className="driver-form-finish-chip is-neutral">-</span>
                )}
              </div>

              <div className="driver-form-stats">
                <div className="driver-form-stat">
                  <span className="driver-form-stat-label">Avg finish</span>
                  <strong>{formatDriverFormMetric(row?.avgFinish)}</strong>
                </div>
                <div className="driver-form-stat">
                  <span className="driver-form-stat-label">Quali delta</span>
                  <strong className={Number(row?.avgGain) > 0 ? "driver-form-positive" : (Number(row?.avgGain) < 0 ? "driver-form-negative" : "")}>
                    {Number.isFinite(row?.avgGain) ? `${row.avgGain > 0 ? "+" : ""}${formatDriverFormMetric(row.avgGain)}` : "-"}
                  </strong>
                </div>
                <div className="driver-form-stat">
                  <span className="driver-form-stat-label">Recent pts</span>
                  <strong>{formatDriverFormMetric(row?.totalPoints, 0)}</strong>
                </div>
              </div>

              <div className="driver-form-footer">
                <span>{formatDriverFormMetric(row?.wins, 0)} wins</span>
                <span>{formatDriverFormMetric(row?.podiums, 0)} podiums</span>
              </div>
            </article>
          ))}
        </div>
      ) : (
        <div className="driver-form-empty">No recent form data yet.</div>
      )}
    </div>
  );
}
