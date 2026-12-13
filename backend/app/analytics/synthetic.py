"""Legacy synthetic helpers, unused by the API."""

from __future__ import annotations

import numpy as np


def moving_average(signal: list[float], window: int) -> list[float]:
    if not signal:
        return []
    w = max(1, window)
    padded = np.pad(np.array(signal, dtype=float), (w - 1, 0), mode="edge")
    kernel = np.ones(w) / w
    filtered = np.convolve(padded, kernel, mode="valid")
    return filtered.tolist()


def _build_synthetic_telemetry_trace(
    season: int,
    round_no: int,
    driver_name: str,
    driver_position: int,
    lap_no: int,
    total_laps: int,
) -> list[dict]:
    seed = (
        (season * 1000003)
        + (round_no * 10007)
        + (lap_no * 101)
        + sum((idx + 1) * ord(ch) for idx, ch in enumerate(driver_name))
    )
    rng = np.random.default_rng(seed)
    samples_count = 180
    pace_factor = max(0.78, 1.12 - (max(1, driver_position) * 0.011))
    degradation = 1.0 + ((lap_no / max(total_laps, 1)) * 0.02)

    def _is_drs_zone(progress_value: float) -> bool:
        return (
            (0.10 < progress_value < 0.18)
            or (0.44 < progress_value < 0.54)
            or (0.79 < progress_value < 0.88)
        )

    rows: list[dict] = []
    for sample_idx in range(samples_count):
        progress = sample_idx / max(samples_count - 1, 1)
        corner_phase = abs(np.sin((progress * np.pi * 2 * 6.0) + (driver_position * 0.13)))
        hairpin_phase = abs(np.sin((progress * np.pi * 2 * 2.35) + (lap_no * 0.07)))
        corner_intensity = min(1.0, (0.72 * corner_phase) + (0.42 * hairpin_phase))
        straight_factor = max(0.0, 1.0 - corner_intensity)

        brake = (corner_intensity * 86.0) + rng.normal(0, 4.5)
        brake = max(0.0, min(100.0, brake * (1.02 / pace_factor)))

        throttle = (34.0 + (straight_factor * 74.0) - (corner_intensity * 16.0)) + rng.normal(0, 3.2)
        throttle = max(0.0, min(100.0, throttle))

        speed = (
            90.0
            + (straight_factor * 210.0)
            + (throttle * 0.72)
            - (brake * 0.93)
            + (pace_factor * 12.0)
            - ((degradation - 1.0) * 95.0)
        )
        speed += rng.normal(0, 3.0)

        drs_zone = _is_drs_zone(progress)
        drs = int(drs_zone and throttle > 82.0 and brake < 12.0 and speed > 235.0)
        if drs:
            speed += 16.0 + rng.normal(0, 2.0)

        speed = max(70.0, min(370.0, speed))
        if speed < 95:
            gear = 1
        elif speed < 125:
            gear = 2
        elif speed < 155:
            gear = 3
        elif speed < 185:
            gear = 4
        elif speed < 215:
            gear = 5
        elif speed < 248:
            gear = 6
        elif speed < 286:
            gear = 7
        else:
            gear = 8
        rpm = 6100.0 + (gear * 930.0) + (throttle * 39.0) + (drs * 240.0) + rng.normal(0, 140.0)
        rpm = int(round(max(6000.0, min(15200.0, rpm))))

        rows.append(
            {
                "sample": sample_idx + 1,
                "distance_pct": round(progress * 100.0, 2),
                "speed": round(float(speed), 2),
                "gear": gear,
                "throttle": round(float(throttle), 2),
                "brake": round(float(brake), 2),
                "rpm": rpm,
                "drs": drs,
            }
        )

    return rows


def build_engineering_telemetry(round_no: int, driver_result: dict) -> dict:
    seed = (round_no * 1000) + sum(ord(c) for c in driver_result["driver"])
    rng = np.random.default_rng(seed)
    lap_len = 70
    position = max(1, int(driver_result["position"]))

    # Better race positions tend to produce stronger traces.
    base_speed = 295 - position * 1.8 + rng.normal(0, 1.2)
    speed = [base_speed + np.sin(i / 6.0) * 18 + rng.normal(0, 1.8) for i in range(lap_len)]
    throttle = [88 + np.sin(i / 8.5) * 11 - (position * 0.22) + rng.normal(0, 2.2) for i in range(lap_len)]
    brake = [max(0.0, 22 - np.sin(i / 4.3) * 24 + rng.normal(0, 2.0) + position * 0.28) for i in range(lap_len)]

    speed = [max(120.0, min(360.0, x)) for x in speed]
    throttle = [max(0.0, min(100.0, x)) for x in throttle]
    brake = [max(0.0, min(100.0, x)) for x in brake]

    smoothed = {
        "speed": moving_average(speed, 4),
        "throttle": moving_average(throttle, 4),
        "brake": moving_average(brake, 4),
    }

    telemetry_summary = {
        "max_speed": round(max(speed), 2),
        "avg_speed": round(float(np.mean(speed)), 2),
        "drs_usage_estimate_pct": round(sum(1 for x in throttle if x > 95) / len(throttle) * 100, 2),
    }
    return {"smoothed": smoothed, "summary": telemetry_summary}
