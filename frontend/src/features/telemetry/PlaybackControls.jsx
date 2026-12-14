import React, { useCallback, useEffect, useReducer } from "react";
import { formatMetricSeconds } from "../../shared/formatting.js";
import { advanceClock, playbackClock, stepTime } from "./playbackClock.js";

export function usePlayback(start, end, time = start) {
  const [clock, dispatch] = useReducer(advanceClock, null, () => ({ ...playbackClock(start, end), time }));
  const send = useCallback((type, value) => dispatch({ type, value, now: performance.now() }), []);
  useEffect(() => {
    if (!clock.playing) return;
    let frame;
    function tick() {
      send("tick");
      frame = requestAnimationFrame(tick);
    }
    const pause = () => send("pause");
    const onVisibility = () => { if (document.hidden) pause(); };
    frame = requestAnimationFrame(tick);
    document.addEventListener("visibilitychange", onVisibility);
    window.addEventListener("pagehide", pause);
    return () => {
      cancelAnimationFrame(frame);
      document.removeEventListener("visibilitychange", onVisibility);
      window.removeEventListener("pagehide", pause);
    };
  }, [clock.playing, send]);
  return [clock, send];
}

export function PlaybackControls({ clock, rows, send, seek, scope = "Lap" }) {
  const { time, playing, rate, start, end } = clock;
  const previous = stepTime(rows, time, -1);
  const next = stepTime(rows, time, 1);
  return <div className="replay-transport">
    <div className="replay-bar">
      <div className="replay-group">
        <button type="button" aria-label={"Restart " + scope.toLowerCase()} title="Restart" onClick={() => send("restart")}>↺</button>
        <button type="button" aria-label="Previous observation" title="Previous observation"
          disabled={previous == null} onClick={() => seek(previous)}>❮</button>
        <button type="button" className="replay-play" disabled={start === end}
          onClick={() => send(playing ? "pause" : "play")}>{playing ? "Ⅱ Pause" : "▶ Play"}</button>
        <button type="button" aria-label="Next observation" title="Next observation"
          disabled={next == null} onClick={() => seek(next)}>❯</button>
        <select aria-label="Playback speed" value={rate} onChange={e => send("rate", Number(e.target.value))}>
          {[.5, 1, 2, 5, 10].map(speed => <option key={speed} value={speed}>{speed}×</option>)}
        </select>
      </div>
      <strong>Elapsed <span>{formatMetricSeconds(time)}</span></strong>
    </div>
    <input type="range" aria-label={scope + " elapsed time"} aria-valuetext={formatMetricSeconds(time)}
      min={start} max={end} step="any" value={time} disabled={start === end}
      onChange={e => seek(Number(e.target.value))} />
    <div className="replay-bar"><span>{formatMetricSeconds(start)}</span><span>{formatMetricSeconds(end)}</span></div>
  </div>;
}
