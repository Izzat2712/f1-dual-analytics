import React, { useState, useMemo, useEffect } from "react";
import { useQuery } from "@tanstack/react-query";
import { queries } from "../shared/queries.js";
import { changeSelection, hasSprint, readSelection, resolveRound, resolveSeason, resolveSession, workspaceActivity, writeSelection } from "./selection.js";
import WorkspaceNav from "./WorkspaceNav.jsx";
import { Analytics } from "@vercel/analytics/react";
import CasualPanel from "../features/casual/CasualPanel.jsx";
import SessionCountdown from "../features/countdown/SessionCountdown.jsx";
import EngineeringPanel from "../features/engineering/EngineeringPanel.jsx";
import GithubIcon from "../shared/GithubIcon.jsx";
import "../styles.css";

function LinkedinIcon() {
  return (
    <svg viewBox="0 0 24 24" aria-hidden="true" focusable="false">
      <path
        fill="currentColor"
        d="M4.98 3.5C4.98 4.88 3.86 6 2.49 6S0 4.88 0 3.5 1.12 1 2.49 1s2.49 1.12 2.49 2.5ZM.5 8h4V23h-4V8Zm7 0h3.83v2.05h.05c.53-1.01 1.84-2.08 3.79-2.08 4.05 0 4.8 2.67 4.8 6.14V23h-4v-7.84c0-1.87-.03-4.28-2.61-4.28-2.61 0-3.01 2.04-3.01 4.15V23h-4V8Z"
      />
    </svg>
  );
}

export default function App() {
  const [selection, setSelection] = useState(() => readSelection(window.location.search));
  const [formTab, setFormTab] = useState("recent");
  const [championshipTab, setChampionshipTab] = useState("standings");
  const { mode } = selection;
  const workspace = selection.workspaces[mode];
  const activity = workspaceActivity(mode, workspace, formTab, championshipTab);
  const seasonsQuery = useQuery(queries.seasons());
  const seasons = seasonsQuery.data?.seasons || [];
  const latestSeason = resolveSeason(null, seasons, seasonsQuery.isPending);
  const season = resolveSeason(selection.season, seasons, seasonsQuery.isPending);
  const invalidSeason = selection.season !== null && season !== null && selection.season !== season;
  const schedule = useQuery(queries.schedule(season));
  const rounds = useQuery(queries.rounds(season));
  const overviewQuery = useQuery(queries.overview(season, activity.overview));
  const overview = overviewQuery.data;
  const roundsSummary = rounds.data?.rounds;
  const scheduledRounds = schedule.data?.rounds;
  const candidate = season && !rounds.isPending
    ? resolveRound(invalidSeason ? null : selection.round, roundsSummary, scheduledRounds, !schedule.isPending, Date.now())
    : null;
  const roundNo = !invalidSeason && candidate === selection.round ? candidate : null;
  const results = useQuery(queries.results(season, roundNo));
  const race = useMemo(() => results.data && { ...results.data, season }, [results.data, season]);
  const summary = roundsSummary?.find(row => Number(row.round) === roundNo);
  const scheduledRound = scheduledRounds?.find(row => Number(row.round) === roundNo);
  const sprintAvailable = hasSprint(summary, scheduledRound, race);
  const sessionChecked = Boolean(roundNo && !schedule.isPending
    && (race || (results.isError && scheduledRound?.session_schedule?.length)));
  const compatibleSession = resolveSession(selection.session, sprintAvailable, sessionChecked);
  const session = compatibleSession === selection.session ? compatibleSession : null;
  const sprintRejected = compatibleSession === "race" && selection.session === "sprint";
  const visibleQueries = [seasonsQuery, schedule, rounds, results];
  if (activity.overview) visibleQueries.push(overviewQuery);
  const failure = visibleQueries.find(item => item.error);
  const loading = visibleQueries.some(item => item.isLoading);

  useEffect(() => {
    if (invalidSeason || (candidate && candidate !== selection.round) || sprintRejected) {
      setSelection(current => {
        // Ignore reconciliation for a context the user has already left.
        if (current.season !== selection.season || current.round !== selection.round || current.session !== selection.session) return current;
        if (invalidSeason) return changeSelection(current, { season, round: candidate });
        if (candidate && current.round === null) return { ...current, round: candidate };
        if (candidate && candidate !== current.round) return changeSelection(current, { round: candidate });
        return changeSelection(current, { session: "race" });
      });
    }
  }, [invalidSeason, season, candidate, sprintRejected, selection.season, selection.round, selection.session]);

  useEffect(() => {
    function restore() {
      setSelection(readSelection(window.location.search));
    }
    window.addEventListener("popstate", restore);
    return () => window.removeEventListener("popstate", restore);
  }, []);

  useEffect(() => {
    const url = new URL(window.location.href);
    const search = writeSelection(url.search, { ...selection, season: selection.season ?? season });
    if (search !== url.search.slice(1)) {
      url.search = search;
      window.history.replaceState(window.history.state, "", url);
    }
  }, [selection, season]);

  const roundOptions = rounds.isPending ? [] : roundsSummary?.length ? roundsSummary : scheduledRounds || [];
  const track = race?.track || scheduledRound?.track;

  return (
    <div className="page">
      <section className="hero">
        <div className="hero-main">
          <div className="hero-left">
            <h1>Dual-Mode Formula 1 Analytics Platform</h1>

            <div className="track-ribbon">
              <span className="track-chip">{track?.name || summary?.circuit || (loading ? "Track loading..." : "Track unavailable")}</span>
              <span className="track-chip">{track?.country || summary?.country || "—"}</span>
              <span className="track-chip">{track?.locality || "—"}</span>
              <span className="track-chip">Date {race?.date || summary?.date || "—"}</span>
            </div>

            <div className="mode-switch">
              <button type="button" aria-pressed={mode === "casual"} className={mode === "casual" ? "active" : ""} onClick={() => setSelection(current => ({ ...current, mode: "casual" }))}>Casual Mode</button>
              <button type="button" aria-pressed={mode === "engineering"} className={mode === "engineering" ? "active" : ""} onClick={() => setSelection(current => ({ ...current, mode: "engineering" }))}>Nerd Mode</button>
              <div className="form-row">
                <label className="small" htmlFor="analysis-season">Season</label>
                <select id="analysis-season" disabled={!seasons.length} value={season ?? ""} onChange={(e) => setSelection(current => changeSelection(current, { season: Number(e.target.value) }))}>
                  {!seasons.length && <option value={season ?? ""}>{season ?? "Loading…"}</option>}
                  {seasons.map((s) => (
                    <option key={s} value={s}>{s}</option>
                  ))}
                </select>
              </div>
              <div className="form-row">
                <label className="small" htmlFor="analysis-round">Round</label>
                <select
                  id="analysis-round"
                  disabled={!roundOptions.length}
                  value={roundNo ?? ""}
                  onChange={(e) => setSelection(current => changeSelection(current, { season, round: Number(e.target.value) }))}
                >
                  {!roundNo && <option value="" disabled>{loading ? "Loading…" : "Choose round"}</option>}
                  {roundOptions.map(row => <option key={row.round} value={row.round}>Round {row.round} - {row.race_name}</option>)}
                  {!roundOptions.length && roundNo && <option value={roundNo}>Round {roundNo}</option>}
                </select>
              </div>
              <div className="form-row">
                <label className="small" htmlFor="analysis-session">Session</label>
                <select
                  id="analysis-session"
                  value={session ?? ""}
                  disabled={!roundNo}
                  onChange={e => setSelection(current => changeSelection(current, { session: e.target.value }))}
                >
                  {!session && <option value="" disabled>{loading ? "Checking sprint…" : "Sprint unavailable"}</option>}
                  <option value="race">Race</option>
                  {sprintAvailable && <option value="sprint">Sprint</option>}
                </select>
              </div>
            </div>
            <div className="hero-note-row">
              <div className="hero-warning-note">
                Warning: first-time load might be slow. If buggy, please refresh the page.
              </div>
              <div className="hero-social-links">
                <a
                  className="hero-social-link"
                  href="https://github.com/Izzat2712"
                  target="_blank"
                  rel="noopener noreferrer"
                  aria-label="Izzat GitHub profile"
                  title="GitHub"
                >
                  <GithubIcon />
                </a>
                <a
                  className="hero-social-link"
                  href="https://www.linkedin.com/in/izzat-zakhir-673b99321"
                  target="_blank"
                  rel="noopener noreferrer"
                  aria-label="Izzat LinkedIn profile"
                  title="LinkedIn"
                >
                  <LinkedinIcon />
                </a>
              </div>
            </div>
          </div>
          <SessionCountdown season={latestSeason} />
        </div>
      </section>

      {failure && <div className="small" role="alert">Some data is unavailable. {failure.error.message}</div>}
      {loading && <div className="small" role="status">Loading season and round data...</div>}
      <main>
        <WorkspaceNav mode={mode} workspace={workspace} onChange={id => setSelection(current => ({
          ...current, workspaces: { ...current.workspaces, [current.mode]: id },
        }))} />
        <CasualPanel key={season} activity={activity} overview={overview} race={race} roundsSummary={roundsSummary}
          formTab={formTab} onFormTabChange={setFormTab}
          championshipTab={championshipTab} onChampionshipTabChange={setChampionshipTab}
          roundNo={roundNo} season={season} session={session} sprintAvailable={sprintAvailable} />
        <EngineeringPanel activity={activity} roundNo={roundNo} season={season} race={race} session={session}
          selection={selection} setSelection={setSelection} />
      </main>
      <Analytics />
    </div>
  );
}
