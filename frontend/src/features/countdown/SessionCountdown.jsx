import React, { useState, useEffect, useMemo } from "react";
import { useQuery } from "@tanstack/react-query";
import { queries } from "../../shared/queries.js";
import { parseSessionTimestamp } from "../../shared/sessionSchedule.js";
import { countryToIso2, countryToFlagEmoji } from "../../shared/countryFlags.js";

function formatCountdownParts(diffMs) {
  const totalSeconds = Math.max(0, Math.floor(diffMs / 1000));
  const days = Math.floor(totalSeconds / 86400);
  const hours = Math.floor((totalSeconds % 86400) / 3600);
  const minutes = Math.floor((totalSeconds % 3600) / 60);
  const seconds = totalSeconds % 60;
  return {
    days: String(days).padStart(2, "0"),
    hours: String(hours).padStart(2, "0"),
    minutes: String(minutes).padStart(2, "0"),
    seconds: String(seconds).padStart(2, "0"),
  };
}

function formatLocalStart(ts) {
  if (!Number.isFinite(ts)) return "-";
  try {
    return new Intl.DateTimeFormat(undefined, {
      weekday: "short",
      month: "short",
      day: "numeric",
      hour: "2-digit",
      minute: "2-digit",
      timeZoneName: "short",
    }).format(new Date(ts));
  } catch {
    return new Date(ts).toLocaleString();
  }
}

function formatCountdownSessionLabel(label) {
  const raw = String(label || "Session").trim();
  return raw.replace(/^Practice(\s+\d+)?$/i, (_, num = "") => `Free Practice${num}`);
}

function formatCountdownSessionChipLabel(code, label) {
  const normalizedCode = String(code || "").trim().toLowerCase();
  const codeLabels = {
    practice_1: "FP1",
    practice_2: "FP2",
    practice_3: "FP3",
    sprint_qualifying: "SQ",
    sprint: "SPR",
    qualifying: "Q",
    race: "RACE",
  };
  if (codeLabels[normalizedCode]) return codeLabels[normalizedCode];

  const normalizedLabel = formatCountdownSessionLabel(label).trim().toUpperCase();
  if (normalizedLabel === "QUALIFYING") return "Q";
  if (normalizedLabel === "RACE") return "RACE";
  return normalizedLabel || "SESSION";
}

function formatCountdownSessionChipTime(ts) {
  if (!Number.isFinite(ts)) {
    return { date: "-", time: "-" };
  }
  try {
    const date = new Intl.DateTimeFormat(undefined, {
      month: "short",
      day: "numeric",
    }).format(new Date(ts));
    const time = new Intl.DateTimeFormat(undefined, {
      hour: "2-digit",
      minute: "2-digit",
    }).format(new Date(ts));
    return { date, time };
  } catch {
    const fallback = new Date(ts);
    return {
      date: fallback.toLocaleDateString(),
      time: fallback.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" }),
    };
  }
}

export default function SessionCountdown({ season }) {
  const [nowMs, setNowMs] = useState(() => Date.now());
  const schedule = useQuery(queries.schedule(season));
  const scheduleRounds = schedule.data?.rounds;
  const status = schedule.isPending ? "Loading schedule..." : schedule.error?.message || "Schedule Unavailable";

  useEffect(() => {
    const timer = setInterval(() => setNowMs(Date.now()), 1000);
    return () => clearInterval(timer);
  }, []);

  const normalizedRounds = useMemo(() => {
    return (scheduleRounds || [])
      .map((round) => {
        const roundNumber = Number(round?.round || 0);
        const sessions = (round?.session_schedule || [])
          .map((entry) => {
            const ts = parseSessionTimestamp(entry?.start_utc);
            if (!Number.isFinite(ts)) return null;
            return {
              code: entry?.code || "",
              label: entry?.label || "Session",
              ts,
            };
          })
          .filter(Boolean)
          .sort((a, b) => a.ts - b.ts);

        return {
          round: roundNumber,
          raceName: String(round?.race_name || "Grand Prix"),
          country: round?.track?.country || "",
          sessions,
        };
      })
      .filter((round) => round.round > 0 && round.sessions.length > 0)
      .sort((a, b) => {
        const aFirst = a.sessions[0]?.ts ?? Number.POSITIVE_INFINITY;
        const bFirst = b.sessions[0]?.ts ?? Number.POSITIVE_INFINITY;
        if (aFirst !== bFirst) return aFirst - bFirst;
        return a.round - b.round;
      });
  }, [scheduleRounds]);

  const targetRound = useMemo(() => {
    let bestRound = null;
    let bestSessionTs = Number.POSITIVE_INFINITY;

    for (const round of normalizedRounds) {
      const nextUpcomingSession = round.sessions.find((session) => session.ts > nowMs);
      if (!nextUpcomingSession) continue;
      if (nextUpcomingSession.ts < bestSessionTs) {
        bestSessionTs = nextUpcomingSession.ts;
        bestRound = round;
      }
    }

    return bestRound;
  }, [normalizedRounds, nowMs]);

  const displayRound = targetRound || normalizedRounds[normalizedRounds.length - 1] || null;
  const roundSessions = displayRound?.sessions || [];
  const nextSession = roundSessions.find((session) => session.ts > nowMs) || null;
  const iso2 = countryToIso2(displayRound?.country);
  const flag = countryToFlagEmoji(displayRound?.country);
  const flagImg = iso2 ? `https://flagcdn.com/w40/${iso2.toLowerCase()}.png` : "";
  const raceName = String(displayRound?.raceName || "Next Race");

  const renderHeader = () => (
    <div className="countdown-race">
      {flagImg ? (
        <img className="countdown-flag-img" src={flagImg} alt={`${displayRound?.country || "Country"} flag`} loading="lazy" />
      ) : (
        <span className="countdown-flag">{flag || "F1"}</span>
      )}
      <span>{raceName}</span>
    </div>
  );

  if (!normalizedRounds.length) {
    return (
      <div className="countdown-card countdown-card-split">
        <div className="countdown-top">
          {renderHeader()}
          <div className="countdown-session-strip countdown-session-strip-empty">
            <div className="countdown-session-empty">{status}</div>
          </div>
        </div>
        <div className="countdown-bottom">
          <div className="countdown-session">{status}</div>
          <div className="countdown-time">--d --h --m --s</div>
          <div className="countdown-local-start">Local start: -</div>
        </div>
      </div>
    );
  }

  if (!nextSession) {
    return (
      <div className="countdown-card countdown-card-split">
        <div className="countdown-top">
          {renderHeader()}
          <div className="countdown-session-strip">
            {roundSessions.map((session) => {
              const sessionTime = formatCountdownSessionChipTime(session.ts);
              return (
                <div
                  key={`${displayRound?.round || "round"}-${session.code}-${session.ts}`}
                  className="countdown-session-chip is-complete"
                >
                  <div className="countdown-session-chip-label">{formatCountdownSessionChipLabel(session.code, session.label)}</div>
                  <div className="countdown-session-chip-time">
                    <span className="countdown-session-chip-date">{sessionTime.date}</span>
                    <span className="countdown-session-chip-clock">{sessionTime.time}</span>
                  </div>
                </div>
              );
            })}
          </div>
        </div>
        <div className="countdown-bottom">
          <div className="countdown-session">Race Weekend Complete</div>
          <div className="countdown-time">00d 00h 00m 00s</div>
          <div className="countdown-local-start">Local start: -</div>
        </div>
      </div>
    );
  }

  const parts = formatCountdownParts(nextSession.ts - nowMs);

  return (
    <div className="countdown-card countdown-card-split">
      <div className="countdown-top">
        {renderHeader()}
        <div className="countdown-session-strip">
          {roundSessions.map((session) => {
            const isComplete = session.ts <= nowMs;
            const isNext = session.ts === nextSession.ts;
            const className = [
              "countdown-session-chip",
              isComplete ? "is-complete" : "",
              isNext ? "is-next" : "",
            ].filter(Boolean).join(" ");

            const sessionTime = formatCountdownSessionChipTime(session.ts);

            return (
              <div
                key={`${displayRound?.round || "round"}-${session.code}-${session.ts}`}
                className={className}
              >
                <div className="countdown-session-chip-label">{formatCountdownSessionChipLabel(session.code, session.label)}</div>
                <div className="countdown-session-chip-time">
                  <span className="countdown-session-chip-date">{sessionTime.date}</span>
                  <span className="countdown-session-chip-clock">{sessionTime.time}</span>
                </div>
              </div>
            );
          })}
        </div>
      </div>
      <div className="countdown-bottom">
        <div className="countdown-session">{formatCountdownSessionLabel(nextSession.label).toUpperCase()}</div>
        <div className="countdown-time">
          {parts.days}d {parts.hours}h {parts.minutes}m {parts.seconds}s
        </div>
        <div className="countdown-local-start">Local start: {formatLocalStart(nextSession.ts)}</div>
      </div>
    </div>
  );
}
