import React from "react";
import { formatExpectedPosition } from "../../shared/formatting.js";
import { driverPhotoSlug } from "../../shared/IdentityImages.jsx";
import { teammatePoints } from "./teammateDisplay.js";
import { teammateRaceNumber } from "./teammateIdentity.js";

import SeasonDriverImage from "./SeasonDriverImage.jsx";

const SESSIONS = [["race", "Race"], ["qualifying", "Qualifying"], ["sprint", "Sprint"]];

function DriverFeature({ driver, side, season, constructor, points }) {
  const number = teammateRaceNumber(driverPhotoSlug(driver), season, constructor);
  return (
    <article className={`teammate-driver teammate-side-${side}`}>
      <div className="teammate-driver-id">
        <span>Driver {side.toUpperCase()}</span>
        {number !== undefined && <strong>#{number}</strong>}
      </div>
      <SeasonDriverImage key={`${season}/${constructor}/${driver}`} driver={driver} season={season} constructor={constructor} />
      <h4>{driver}</h4>
      <strong className="teammate-driver-points">{teammatePoints(points)}</strong>
      <span className="small">Shared-event points</span>
    </article>
  );
}

function HeadToHead({ title, summary }) {
  const [a, b] = summary.wins;
  const fill = count => `${summary.comparable ? 100 * count / summary.comparable : 0}%`;
  return (
    <section className="teammate-match-row">
      <h4>{title} H2H</h4>
      <div className="teammate-score">
        <strong className="teammate-side-a">{a}<span> wins</span></strong>
        <span className="small">{summary.ties} {summary.ties === 1 ? "tie" : "ties"}</span>
        <strong className="teammate-side-b">{b}<span> wins</span></strong>
      </div>
      <div className="teammate-score-track" aria-hidden="true">
        <div className="teammate-side-a"><span style={{ width: fill(a) }} /></div>
        <div className="teammate-side-b"><span style={{ width: fill(b) }} /></div>
      </div>
      <div className="small">{summary.comparable} comparable · {summary.excluded} excluded</div>
      {summary.retirements.some(Boolean) && <div className="small">Retirements A / B · {summary.retirements.join(" / ")}</div>}
    </section>
  );
}

function ComparisonRow({ label, values, detail, coverage }) {
  return (
    <div className="teammate-detail-row">
      <div className="teammate-side-a"><strong>{values[0]}</strong>{coverage && <span className="small">{coverage[0]}</span>}</div>
      <div>{label}{detail && <span className="small">{detail}</span>}</div>
      <div className="teammate-side-b"><strong>{values[1]}</strong>{coverage && <span className="small">{coverage[1]}</span>}</div>
    </div>
  );
}

function ComparisonDetails({ race, qualifying, points }) {
  // A median of two millisecond observations may land on a half millisecond.
  const median = qualifying.median_delta_seconds;
  const medianText = median === null ? "—" : `${median > 0 ? "+" : ""}${Number(median.toFixed(6))}s`;
  const coverage = ({ recorded, eligible }) => recorded.map(count => `${count}/${eligible}`);
  return (
    <div className="teammate-details">
      <section>
        <h4>Points coverage</h4>
        <ComparisonRow label="Combined awards" values={coverage(points.combined)} detail="Recorded / eligible" />
        <ComparisonRow label="Race points" values={points.race.totals.map(teammatePoints)} coverage={coverage(points.race)} detail="Recorded / eligible" />
        <ComparisonRow label="Sprint points" values={points.sprint.totals.map(teammatePoints)} coverage={coverage(points.sprint)} detail="Recorded / eligible" />
      </section>
      <section>
        <h4>Results and averages</h4>
        <ComparisonRow label="Race wins" values={race.race_wins} />
        <ComparisonRow label="Podiums" values={race.podiums} />
        <ComparisonRow label="Supported finishes" values={race.supported_positions} />
        <ComparisonRow label="Poles" values={qualifying.poles} />
        <ComparisonRow label="Supported qualifying positions" values={qualifying.supported_positions} />
        <ComparisonRow label="Average finish" values={race.average_position.map(formatExpectedPosition)} detail={`${race.comparable} paired finishes`} />
        <ComparisonRow label="Average qualifying" values={qualifying.average_position.map(formatExpectedPosition)} detail={`${qualifying.comparable} paired positions`} />
      </section>
      <section className="teammate-median">
        <h4>Median qualifying delta</h4>
        <strong>{medianText} {median !== null && (median < 0 ? "· A faster" : median > 0 ? "· B faster" : "· Equal median")}</strong>
        <span className="small">{qualifying.timed} shared rounds with a common valid segment</span>
      </section>
    </div>
  );
}

export default function TeammateComparison({ pair, season, constructor, teamColor, colors, source }) {
  const { race, qualifying, points } = pair;
  return (
    <div className="teammate-comparison" style={{ "--teammate-team": teamColor, "--teammate-a": colors[0], "--teammate-b": colors[1] }}>
      <header className="teammate-comparison-heading">
        <h3>{constructor}</h3>
        <div className="small">{season} · {pair.shared_rounds.length} shared rounds · {source}</div>
      </header>
      <div className="teammate-match">
        {pair.drivers.map((driver, index) => (
          <DriverFeature key={index} driver={driver} side={index === 0 ? "a" : "b"} season={season}
            constructor={constructor} points={points.combined.totals[index]} />
        ))}
        <div className="teammate-match-scores">
          {SESSIONS.map(([key, label]) => <HeadToHead key={key} title={label} summary={pair[key]} />)}
        </div>
      </div>
      <ComparisonDetails race={race} qualifying={qualifying} points={points} />
      <footer className="teammate-notes small">
        <p>Race and sprint H2H require finishing evidence for both drivers. Some sprint rows have neither a time nor a status.</p>
        <p>Shared-event points include recorded awards within the pairing’s coverage. Championship totals cover the full season. A dash marks an incomplete or unavailable value.</p>
      </footer>
    </div>
  );
}
