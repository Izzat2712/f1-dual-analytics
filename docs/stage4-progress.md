# Stage 4 | Advanced telemetry

## Checkpoint and constraints

Stage 3 on `stage2` ends at `2cd1f24bcac888a0cfe0b1f1fb7f5820762e0918`. Baseline 153 backend and 67 frontend tests, entry JS 713.44 kB minified / 203.73 kB gzip.

Keep [Stage 1 constraints and URL recovery](stage1-progress.md), [Stage 2 provider boundaries](stage2-progress.md) and [Stage 3 visual direction, 3.3C decluttering and 3.10-3.11 resource findings](stage3-progress.md). Preserve both modes, public contracts, snapshots, position caches, Actions, manual updater, both requirements files, local work and standard-library-only identity, planner and builder imports. Preserve season-specific identity imagery and colours, accessible responsive charts, progressive disclosure and plain-language limitations. Keep diagnostic details out of the dashboard.

FastF1 stays outside the runtime. Historical integration requires explicit opt-in and stays disabled by default. Provider access, ingestion, redistribution, imagery, geometry rights and production release require separate clearance. No live validation or ingestion in 4.0 or 4.1.

| Protected untracked path | Stage 3.10 SHA-256 |
| --- | --- |
| `backend/data/positions_cache/2026_15_race.json` | `7DF4963C9295F680CD6220F16005E467797A2092C18951CDBA4C175F6C816994` |
| `backend/data/positions_cache/2026_9_sprint.json` | `879F7857AD0C91237C0D9AFB5F2D39D9F62FDA9F0EF238748CD5DA01E9900B21` |
| `push-gp-update.ps1` | `292552C66A5A7DFCEBD49C8946ED396B43455547E28C20DA8AC17AE07B0D911F` |

## 4.0 assessment and roadmap

Conditional pass. Extend the selected-lap pipeline. [OpenF1](https://openf1.org/docs/) documents historical data from 2023, approximate lap starts and roughly 3.7 Hz car observations. No season/session completeness is assumed. Neither runtime telemetry nor the optional historical adapter supplies validated recorded distance. Spatial observations alone cannot establish layout or corner boundaries.

1. **4.1 complete** | Native timestamps, estimated distance and local chart axes.
2. **4.2** | Two-lap alignment, supported deltas and synchronized channels.
3. **4.3** | Brake application, throttle, gear and supported DRS events.
4. **4.4** | Authorized versioned geometry, spatial registration and sector validation.
5. **4.5** | Linked SVG map where validated.
6. **4.6** | Corner windows and local comparisons where supported.
7. **4.7** | Descriptive profiles with comparable clean laps and context.
8. **4.8** | Targeted performance, retention and interaction review.
9. **4.9** | Independent correctness, integration and release-readiness review.

## 4.1 API and methodology

`GET /api/engineering/telemetry/{round_no}/trace?season=2025&session=sprint&driver=Lewis%20Hamilton&lap=fastest&representation=analytical`

Race and sprint only. Accept a lap number, `fastest` or `fast`. Omitted representation or `legacy` preserves the original sample keys, index-based `distance_pct` alias, statistics over all scoped rows including duplicates, up to 220 display samples and empty response. The catalog remains unchanged. Analytical misses have empty samples and coordinates, null coverage and no selected lap. A timed catalog lap cannot guarantee car data.

Analytical success returns the usual selection, source and stats plus `session_key`, `driver_number`, `boundaries`, `provenance`, `coordinates`, `coverage` and native-resolution `samples`. Each sample carries UTC, `elapsed_s`, sample progress, speed (km/h), throttle (%), brake (0/100 application), RPM, gear, raw/interpreted DRS, nullable `estimated_distance_m`, zero-based segment ID, `segment_distance_m` and `break_before`. Code 8 means eligible, 10/12/14 open. Interpretation is unsupported from 2026. Statistics use valid channel readings before display, with no time weighting.

- Require a unique session and canonical session entry, unique number and selected lap. Sort timezone-aware samples, merge equal timestamps and null conflicting channels independently. Preserve zero and neutral. Analytical statistics count each timestamp once.
- Use the approximate provider start and the earlier of duration-based end and next consecutive start when both exist. Clip to [start, end). Request 0.6 s of context per side solely for bracketing. No adjacent samples are returned. End disagreement over 0.6 s blocks the lap total. Known pit flags, including the next out-lap, suppress lap-relative distance. Unreported pit visits cannot be ruled out.
- Integrate `((v0 + v1) / 7.2) * dt_seconds` on native intervals. Interpolate speed only within a valid boundary bracket. The provisional 0.6 s maximum allows about two nominal intervals plus jitter. No extrapolation, circuit-length scaling or assumed movement. Missing speed or longer gaps split distance segments and permanently end lap-relative coordinates. A later supported segment starts locally at zero.
- `coverage.complete` means continuous speed integration with both boundaries supported and no timing conflict or known pit. Only then return `estimated_lap_distance_m`. Check channel counts separately. Segment first/last indices are inclusive and zero-based. Temporal breaks interrupt every chart, missing speed alone leaves other elapsed channels usable.
- Independent cards prefer supported estimated metres with distinct usable positions, then elapsed seconds, then sample progression. Switching axes is local. Legacy backends use sample progress. Native analytical data is unreduced. Preserve TanStack cancellation, deduplication, pending URL selections and confirmed invalid-lap recovery.

## Resource limits and verification

Per process, two concurrent selected loads, 64 window entries and 32 normalized traces keyed by season revision, round, session, provider session, number, resolved lap and bounds. Five-minute success and 15-second miss freshness. Both representations project from the same sorted normalized rows. Selected car requests bypass raw caching. Preserve provider deadlines and throttling. Reject bodies over 1 MiB before decoding and over 2,000 rows including context before sorting. Accepted body bytes, decoded JSON, normalization, per-response projections and serialization still allocate memory. Limits do not cap total process memory.

Offline PASS. 11 focused backend tests, 21 existing API checks within 164 backend tests, 21 focused frontend tests within 71 Node tests. 235 total. Isolated imports, disabled historical reads, protected tracked paths, three hashes and Git whitespace checks passed. One Vite build passed. Entry JS 715.46 kB / 204.44 kB gzip, up 2.02 / 0.71 kB. Telemetry is in the entry chunk. Existing large-chunk warning remains. No browser or live coverage checks.

## 4.2A | Two-lap alignment and estimated time delta

Offline PASS on `stage2`. Backend only. Catalog, legacy and analytical trace responses remain unchanged.

### Comparison API

`GET /api/engineering/telemetry/2/compare?season=2025&session=sprint&driver_a=Lewis%20Hamilton&lap_a=fastest&driver_b=Oscar%20Piastri&lap_b=4`

Use an integer `{round_no}` in place of 2. Required nonempty `driver_a` and `driver_b` follow the trace name resolver. Independent `lap_a` and `lap_b` default to `fastest` and accept `fast` or a lap number. Same-driver selections are supported. Season defaults to 2025 and session to `race`. Only `race` and `sprint` are accepted. Invalid season or malformed lap selectors return 400, unresolved catalog drivers 404 and request validation errors 422.

- The envelope has `season`, `round`, `race`, `session`, shared `session_key`, `a`, `b`, `coordinate`, `units`, `available`, `reason`, `diagnostics`, `limitations`, `overlap`, `aligned` and `recorded_delta_s`.
- Each profile has `driver`, `team`, `driver_number`, `requested`, `selected_lap`, `session_key`, `recorded_lap_s`, `pit_status`, `boundaries`, `provenance`, `first_gap` and native `coverage`. Coverage includes original channel counts, timestamp count, start/end support, timing conflict, completion and estimated total where known. Unresolved fields are null. Missing car data can leave a resolved lap and duration.
- HTTP 200 with `available=false` has null `aligned` and `overlap`. Reasons include `selection_unavailable`, `session_mismatch`, `trace_unavailable`, `pit_excursion`, `unsupported_origin`, `boundary_conflict`, `incompatible_trace`, `insufficient_distance` and `no_overlap`. Per-side checks are in `diagnostics.a/b`. Individual trace endpoints remain usable.
- On success `overlap` gives inclusive `start_m`, `end_m`, `points`, non-null `delta_points` and scope `sample_overlap`. Even two complete input integrations can have different totals and sampled endpoints. `available` describes distance support. Check delta and channels independently.
- `aligned.estimated_distance_m` is the ascending numeric axis. `aligned.delta_s` and all columns of `aligned.a` and `aligned.b` share its indices. Columns are `utc` (native timestamp only), `elapsed_s`, `speed` (km/h), `throttle` (%), `rpm`, `gear`, `brake` (application 0/100), plus `drs_raw` and `drs_state` before 2026. Use the analytical endpoint for full native rows, segments and stats.

### Evidence and calculation

One catalog, season revision, round, session kind and matching resolved OpenF1 session key constrain both selections to the same event and layout. No other layout matching or geometry is attempted. Require the Stage 4.1 analytical channel definitions, units, trapezoidal speed distance, approximate provider start with exact or bracketed support and no boundary conflict over 0.6 s. Reject known pit excursions including a following pit-out. All other pit status remains unverified. A missing end bracket allows partial coverage.

Use only the continuous lap-origin prefix through the last supported sample. Stop at missing speed or distance, segment changes, decreasing distance or invalid time intervals including gaps over 0.6 s. Never resume at a local reset. Intersect the two native distance ranges and take the sorted union inside that positive-width overlap. Round distance keys to nine decimal places in metres to merge floating-point noise. No rescaling, display reduction, extrapolation or synthetic start/end samples. Unique native positions preserve extrema, state transitions and null boundaries.

Interpolate elapsed seconds, speed, throttle and RPM linearly in distance between valid adjacent endpoints. Step gear, brake and DRS from the left with endpoint support. Keep zero, null and unknown distinct. Repeated stationary distances have no unique inverse. Withhold UTC, elapsed time, delta and ambiguous channels there, retaining supported zero speed. Intervals on either side use their own adjacent observations.

`delta_s = elapsed_B(s) - elapsed_A(s)` in seconds, rounded to six decimals. Positive means B took longer, negative means B reached the distance sooner and zero means equal estimated elapsed time. Never rebase at overlap start or fit the endpoint to recorded timing. `recorded_delta_s` uses positive OpenF1 lap durations B minus A for a resolved pair, independently of clipped windows and distance availability. Otherwise it is null. Equal estimated travel distances can refer to different circuit locations due to sampling, integration drift and driving lines. No validated spatial tolerance, finish-line inference or corner attribution.

### Resources and verification

Two sequential selections share one request deadline, existing provider throttling and the two-slot selected-load semaphore. The 32-entry normalized cache key includes season, round, session, revision, representation `normalized_car_v1`, provider session, driver number, resolved lap and bounds. All projections share it. Keep 64 windows, 300 s success and 15 s miss freshness, 1 MiB and 2,000 rows per selected car retrieval including context. At most 4,000 union points. No pair cache, duplicated native arrays in the response, location requests or session-wide car retrieval. Temporary projections, columns and serialization still allocate memory.

Passed 8 comparison tests, 19 focused telemetry tests including those 8, all 21 offline API contracts and 172 backend tests including all 164 prior tests. Isolated standard-library identity, planner and builder imports, disabled historical default, Git diff and whitespace, protected tracked paths and all three SHA-256 baselines passed. Frontend unchanged in 4.2A. Carry forward 71 frontend tests and the 4.1 Vite build at 715.46 kB minified / 204.44 kB gzip with existing chunk warning. Combined regression count 243. No live or browser verification.

### 4.2B integration requirements

1. Keep both prominent profiles with season-specific portraits, team colours, driver, independently resolved lap and recorded time. Preserve existing URLs, pending selection recovery and confirmed invalid-lap handling.
2. Key the cancellable, deduplicated comparison query by season, round, session and both ordered driver/lap selections. Keep individual analytical queries for independent charts and fallback. Avoid showing stale pair data during selection changes.
3. Use one numeric estimated-metres domain and shared index for keyboard and pointer inspection, range zoom/reset and synchronized tooltips. Keep zoom and channel visibility local. Render a speed overlay, signed B minus A delta with a zero line, throttle and RPM lines, stepped brake and gear and only supported DRS. Preserve null breaks and native spacing. Never connect across ambiguous delta points or derive stats from display reductions.
4. Label estimated overlap and show recorded timing separately. Explain the sign, partial coverage and location uncertainty briefly. Keep raw diagnostics behind the scenes. When unavailable retain independent elapsed/sample charts and concise reasons. Preserve accessibility, responsive layout and both modes.

## 4.2B | Synchronized Telemetry workstation

Offline PASS on `stage2`. The Nerd Mode Telemetry route opens a lazy-loaded workstation with two season-aware driver profiles, independent driver and lap selectors, available lap counts, constructor branding and recorded lap timing. Profiles use the existing cutout, portrait and placeholder assets, with driver numbers where the selected response provides them. Cyan A and amber B plus a dashed B trace distinguish teammates.

- The ordered TanStack query uses `season`, `round`, `session`, driver A/lap A and driver B/lap B. It subscribes only in the active workspace with two catalog-validated selections. It shares the catalog, forwards its cancellation signal and uses five-minute success and 15-second unavailable freshness. Unavailable results can revalidate on reuse. A 404 becomes a local unavailable result. Query-key changes switch to the selected pair immediately.
- Pair links use `compareADriver`, `compareALap`, `compareBDriver` and `compareBLap`. Existing per-channel parameters open the individual channel selectors on legacy links. Both formats retain pending selections until catalog coverage confirms the driver and lap. A confirmed invalid lap falls back to Fastest Lap.
- Successful comparisons use the API profiles, recorded delta, overlap and aligned columns. One memoized row array drives every Recharts chart. The shared numeric distance domain uses recorded aligned coordinates. Pointer inspection snaps to an aligned row and the range input provides keyboard navigation over the same rows. The range controls select inclusive aligned bounds and reset to the supported overlap. Channel visibility and range state are local, with one memoized row slice per range. Cursor motion reuses both arrays.
- Speed and signed cumulative delta lead the workspace. The delta has a zero reference, uses B minus A and preserves backend values. Recorded B minus A stays in the profile header. Throttle and RPM use linear segments. Gear, brake application and supported DRS use steps. Nulls break lines. DRS eligibility appears in inspection when reported as raw code 8, chart activation stays closed and DRS is excluded from 2026 onward. The inspection panel shows both elapsed times and visible channel readings. The distance hint explains approximate circuit correspondence.
- A single valid selection loads its analytical trace. When a paired result is unavailable, the selected individual traces load independently using the same query keys as the per-channel selectors. A successful pair uses its own data, with independent trace loading available through the optional channel selectors. Individual plots preserve the Stage 4.1 axes, gap behavior and legacy sample progression. Selections survive temporary availability failures.
- The workstation chunk opens only when the Telemetry workspace is active. Charts reuse the shared rows, disable animations and omit per-point markers. Backend limits, resource budgets and the historical default carry forward.

### Verification

Passed 78 frontend tests including 7 new comparison tests and the existing Stage 1.8 URL recovery checks. Carry forward 172 passing backend tests and all 21 offline API contract checks from 4.2A. Combined regression count 250. Git whitespace, protected tracked paths and all three SHA-256 baselines passed. One Vite production build passed. Verification was offline.

| Bundle | Minified | Gzip |
| --- | ---: | ---: |
| Entry JavaScript | 707.88 kB | 201.92 kB |
| Telemetry workstation JavaScript | 22.69 kB | 7.80 kB |
| Telemetry workstation CSS | 2.83 kB | 0.92 kB |

The entry bundle decreased by 7.58 kB minified and 2.52 kB gzip. Vite still reports the existing large entry chunk warning.

### 4.3 integration requirements

- Build brake application, throttle, gear and supported DRS events from native analytical observations with their timestamps and provenance. Keep null boundaries, the provisional 0.6 s support rule and the 2026-onward DRS exclusion. Distinguish eligibility from activation and brake application from pressure.
- Make event summaries available in Telemetry with progressive disclosure. Use the workstation's estimated-distance cursor and range only for events with defensible lap-relative distance. Keep elapsed-time inspection available independently and preserve the recorded versus estimated timing distinction.
- Keep event detection independent of chart visibility, display slicing and aligned interpolation. Carry forward selected retrieval limits and the existing query keys. Circuit registration and geometry remain separate work.

## 4.3A | Native channel analysis

Offline PASS on `stage2`. Backend only. The 4.2B workstation remains unchanged.

### Selected-lap API

`GET /api/engineering/telemetry/{round_no}/trace?season=2025&session=sprint&driver=Lewis%20Hamilton&lap=fastest&representation=channels`

Use a catalog driver and a lap number, `fastest` (default) or `fast`. Session is race (default) or sprint. Season defaults to 2025. Existing selection errors, catalog, legacy and analytical traces and comparison contracts continue unchanged.

- One response per selection. Top-level season, round, race, session and representation accompany `lap` (the 4.2A profile), `source`, `available`, `channels` and internal `diagnostics`. Match resolved session key, driver number and selected lap. The profile includes requested lap, recorded lap seconds, approximate UTC boundaries, provenance and **speed/distance** coverage. Pit status is excursion or unverified. Unknown pit history never establishes a clean lap.
- A missing trace returns unavailable with empty channels and retains any resolved identity. A native result includes `window_s`, `thresholds_pct` and `limitations`. Source is OpenF1 selected car data and lap timing. Availability means at least one channel has supported time. No samples or aligned arrays are returned.
- Each supported channel exposes `valid_samples` out of `lap.coverage.timestamp_count`, `valid_s`, `coverage_pct` of the clipped window, boundary support, `complete`, `available`, `exposure` (state, seconds, pct), `counts` and `events`. No supported time gives null exposure and counts. An isolated active observation may still have a partial record with null supported duration. Unsupported DRS returns only availability, reason and zero classified samples.

### Evidence and definitions

Use the 4.1 timestamp merge and channel validation. Each consecutive pair needs two valid readings for that channel and a positive gap at most 0.6 s before clipping. Attribute [left, right) to the earlier state, including bracketed lap edges. A change is estimated at the first new reading inside the window. Context only brackets edges. No change is counted at the exclusive end or inferred at the origin. Reset on unknown readings and gaps. Complete coverage requires continuous support at both edges with no timing conflict. Exposure percentages divide state seconds by that channel's valid seconds. Zero is valid. A final observed state without subsequent support earns no extra time.

- Brake 100 means applied and 0 means off. DRS uses the existing interpretation through 2025. Codes 10/12/14 are active, 0/1 closed and 8 eligible but inactive. Unknowns break support. `codes` retains raw values, classifications and sample counts. No DRS analysis from 2026.
- Brake and DRS events are supported active spans. Start/end points carry UTC, elapsed seconds and nullable estimated metres. Reasons distinguish transition, lap edge, missing reading, gap or unobserved edge. Both changes are required for a complete event. Only transitions increment application/release or activation/deactivation counts. Resumed spans never establish another onset by themselves. `supported_s` describes only the observed portion. Brake endpoint speeds are km/h, interpolated only at bracketed edges. Signed reduction is start minus end where both speeds and time exist. It can be negative. No pressure, force, energy, efficiency or causal speed or time attribution.
- Throttle exposure uses <=2% off, >=98% full and partial between them, allowing a small margin at the pedal limits. Separate event detection applies at >=5% and releases at <=2%. The intervening band retains prior state to suppress chatter and starts unknown after interruptions. Position cannot establish engine power, braking or coasting.
- Gear exposure lists integer states with supported time including neutral 0. Each observed increase or decrease counts once by direction, including changes involving neutral. Absolute differences above one also increment `multi_gear`. No invented intermediate shifts or gearbox judgments. Gear and throttle events carry kind, from/to and the change point.
- Stable IDs combine resolved session, driver number, lap, channel and start/change UTC. Distance uses only 4.1 lap-origin coordinates, including a supported total at the end. Local segment metres never substitute. Elapsed time survives lost distance.

### Resources and verification

Four linear channel scans over one analytical projection. Temporary boundary context stays internal. No derived cache, retained trace copies, additional provider path or location data. Event output grows with observations. Shared request budgets, two selected loads, 64 windows, 32 normalized entries, 2,000 observations and 1 MiB per selected car response remain. Success freshness 300 seconds, unavailable recovery 15 seconds. Historical integration stays disabled by default.

Passed 7 new tests within 26 focused telemetry tests, 21 offline API contracts and all 179 backend tests. Isolated standard-library identity, planner and builder imports, historical default, Git whitespace, protected tracked paths and all three protected hashes passed. Carry forward 78 frontend tests for 257 combined and the 4.2B build. Entry JS 707.88 kB minified / 201.92 kB gzip, lazy Telemetry JS 22.69 / 7.80 kB. Existing entry chunk warning remains. No live or browser checks.

### 4.3B frontend handoff

- Load channels independently for each catalog-validated selection only while Channel Analysis is active. Key TanStack queries by representation, season, round, session, driver and lap. Forward cancellation, deduplicate identical selections, use 300/15-second freshness and retain ordered A/B slots and URL recovery. Keep existing trace and comparison keys.
- Lead with accessible interactive brake spans, throttle exposure bars, gear occupancy and observed shift markers, and supported DRS intervals. Style partial edges distinctly. Separate eligibility from activation and hide DRS from 2026. Preserve season branding, cyan A and dashed amber B. Show valid time and concise gaps. Reveal sample detail and definitions on inspection. Keep diagnostics and raw uncertainty codes in developer tools.
- Select by event ID. Link supported points inside the current overlap/range to the nearest existing shared distance row with pointer and keyboard controls. Preserve exact native event values in inspection. Never clamp out-of-range events to a misleading row. Offer independent elapsed-time inspection whenever alignment or metres are unavailable. Range and visibility never recompute totals.
- Compare whole-lap summaries only for matching season, round, session and resolved session key with complete coverage for that channel and no known pit excursion. Show partial results independently with their own denominators. Keep recorded timing separate from estimates. No ordinal pairing, inferred zones, corners, event time gains or effectiveness scores.

## 4.3B | Interactive Channel Analysis

Offline PASS on `stage2`. Synchronized charts open by default. Channel Analysis reuses the workstation's A/B driver profiles, season branding and catalog-validated lap selectors. Existing URL parameters, pending selections, confirmed invalid-lap recovery and legacy individual channel selectors remain in use. The mode and channel choices are local UI state.

- `TelemetryWorkstation` starts independent, cancellable queries only for validated selections while Channel Analysis is active. The trace query key includes season, round, session, driver, lap and the channels representation. Identical selection keys share one query. Successful results stay fresh for 300 seconds and unavailable results for 15 seconds. Missing routes, unsupported representation responses and legacy trace payloads produce local unavailable states. A failed lap leaves the other lap usable. Channel and event selection use the current query data.
- The lazy `ChannelAnalysis` view uses backend exposure, thresholds, counts and native events. Braking and DRS show active exposure and solid or dashed event spans. Throttle uses a stacked exposure bar and application/release markers. Gears use occupancy bars on a common percentage scale and observed shift markers, including neutral and multi-gear jumps. Timelines use lap elapsed seconds, support pointer selection and provide keyboard-accessible event buttons. Coverage is visible per lane with sample counts and interpretation behind information hints. DRS eligibility and unknown observations are distinguished without showing raw diagnostics. The DRS tab is excluded from 2026.
- The inspector retains native UTC, elapsed time, estimated metres and supported event values. The synchronized chart action checks resolved lap identity, active comparison range and supported grid readings, then positions the shared cursor and reveals the relevant channel. Driver selections and chart range survive the action. When the link is unavailable, the native inspector remains usable and an explicit elapsed-time action loads one analytical trace via its existing query key. An elapsed marker requires supported plotted observations. Chart cursor movement stays local to the comparison charts.
- Full-lap comparability requires the same resolved session and complete channel coverage without a known pit excursion or timing conflict. Partial laps retain their own covered-time denominators. The view presents independent descriptive values without calculating differences or pairing events. Pit status stays unverified unless an excursion is recorded. Timeline graphics batch events into SVG paths.

### Verification

Passed all 84 frontend tests, including 6 new channel tests and the existing Stage 1.8 URL recovery cases. Carry forward 179 backend tests and 21 offline API contracts. Combined regression count 263. Git whitespace, protected tracked paths and all three protected SHA-256 baselines passed. One Vite production build passed with the existing large entry-chunk warning. Verification was offline.

| Bundle | Minified | Gzip |
| --- | ---: | ---: |
| Entry JavaScript | 708.44 kB | 202.04 kB |
| Telemetry workstation JavaScript | 27.27 kB | 9.47 kB |
| Telemetry workstation CSS | 2.97 kB | 0.97 kB |
| Channel Analysis JavaScript | 9.68 kB | 3.62 kB |
| Channel Analysis CSS | 2.57 kB | 0.94 kB |

### Stage 4.4 readiness

The workstation can accept a future validated spatial coordinate through stable native event selection and shared cursor linking. Stage 4.4 is ready for assessment of geometry sources, rights, versioning and registration evidence. Current speed-integrated metres remain approximate lap-relative coordinates. Spatial linkage depends on separately validated registration and sector evidence.

## 4.4 | Circuit geometry and spatial synchronization

**CONDITIONAL PASS for assessment.** No layout or spatial stream cleared for integration. Documentation only. No new code, API, assets, caches or dependencies. The smallest useful fallback is the existing synchronized charts and native event inspector.

| Capability | Decision | Evidence still needed |
| --- | --- | --- |
| A. Circuit illustration | Feasible in principle, pending one approved asset | Pinned vector, credit and source review, verified event-to-layout match |
| B. Registered progression | Deferred | Directed measured path, timing-line anchor, compatible coordinate transform and independent registration checks |
| C. Recorded spatial traces | Deferred independently of B | Authorized matching car and location samples, clock and lap checks, coverage and accuracy evidence. A native-frame trace could exist without a map transform. |

### Evidence and rights

**Local inventory.** The 2021–2026 snapshot track keys are name, country and locality. Tracked public imagery covers drivers, teams and placeholders. No circuit image, georeferenced path or layout manifest found. H2H's track layout consists of three timing buttons. Position caches track running order. The optional FastF1 batch trace selects native car channels only. Historical reads remain off by default. `CircuitIdentity` already accepts a layout ID and provider references, but `services/telemetry._resolve_window` constructs an empty circuit ID. Session selection and entry resolution can scope observations without proving layout.

- **Preferred illustration candidate.** [F1 Circuits SVG](https://github.com/julesr0y/f1-circuits-svg#readme) documents 78 circuits, 160 layouts, per-layout IDs and season ranges including discontinuous years. Minimal paths use a 500 × 500 SVG viewBox. Optional display rotation gives no physical orientation calibration. Pit changes are excluded. No verified timing origin, travel direction, sector gates or corner intervals in the minimal format. [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/) allows adaptation and redistribution with credit, source and licence links, retained notices and indicated changes. Review the chosen revision's inputs including [OpenStreetMap attribution and ODbL obligations](https://www.openstreetmap.org/copyright), Wikipedia and Motorsport Magazine. Pin and check each variant against event records, including multiple configurations in one season. No asset acquired.
- **Geographic alternative.** [Bacinger's circuit repository](https://github.com/bacinger/f1-circuits#readme) lists international tracks and location points. [GeoJSON](https://www.rfc-editor.org/rfc/rfc7946#section-4) specifies WGS 84 longitude/latitude in degrees. Confirm compliance per file and use a metric projection before measuring. The altitude field can use a nearby city. It cannot locate the timing line. No guaranteed event history, first-vertex anchor, driving order, sectors, numbered turns, windows or pit branches. [MIT terms](https://github.com/bacinger/f1-circuits/blob/master/LICENSE.md) permit copying and modification with copyright and permission notices. Review upstream map and other source rights separately. Pin revisions and manually maintain the event mapping.
- **[OpenF1](https://openf1.org/docs/#location).** Historical access from 2023 leaves 2021–22 uncovered and individual sessions unverified. Location rows carry UTC, meeting, session, driver and approximate Cartesian XYZ at about 3.7 Hz. No lap field, published unit, calibrated axes, geographic tie or reliable lateral detail. The origin appears arbitrary. No path, start line, direction, pit branch, sector geometry or corner labels. Check schema, cadence and clock behavior per event. [Meetings](https://openf1.org/docs/#meetings) supplies a circuit key and links to an image and MultiViewer metadata. Treat the image as illustration only. Neither link establishes layout validity or reuse rights. [OpenF1's stated uses](https://openf1.org/) include research and noncommercial fan projects. Confirm access and separate display, retention and redistribution rights before use. [Formula 1 guidelines](https://www.formula1.com/en/information/guidelines.4EOKE9RRqevL4niTK9kWyt) restrict official graphics and substantial timing reuse.
- **FastF1 and MultiViewer.** [Year and circuit key lookup](https://github.com/theOehrly/Fast-F1/blob/main/fastf1/mvapi/api.py) can miss event variants. [CircuitInfo](https://github.com/theOehrly/Fast-F1/blob/main/fastf1/mvapi/data.py) exposes manually placed XY corner numbers and optional letters, angles, marshal lights, marshal sectors and display rotation. Marker distance uses a reference lap's closest XY sample. This cannot validate crossings, official timing splits, entry/exit, pit routing, a directed centreline or a finish anchor. [FastF1 position documentation in source](https://github.com/theOehrly/Fast-F1/blob/main/fastf1/_api.py) describes tenths of a metre from 2020 for that feed only. Do not transfer units to OpenF1. Coverage would require version and per-event checks. The [software licence](https://github.com/theOehrly/Fast-F1/blob/main/LICENSE) grants no independent feed rights. No direct MultiViewer access or republication grant established. Keep both outside this workflow.
- **Event verification.** The [2025 Chinese GP FIA index, document 8](https://www.fia.com/documents/championships/fia-formula-one-world-championship-14/season/season-2025-2071/event/Chinese%20Grand%20Prix) identifies a circuit map and pit-lane drawing. Check the applicable revision per event. The index alone confirms no machine-readable frame, scale, driving order, control line, split coordinates or turn windows. Use as a reference subject to [FIA terms](https://www.fia.com/sites/default/files/basicpage/file/Terms%20and%20Conditions%20FIA%20Website.pdf), with no assumed right to trace or republish diagrams.

### Proposed registration and synchronization

1. Bind an explicit list of meeting/session IDs and provider circuit references to canonical circuit ID, layout ID and immutable revision. Unknown or conflicting variants stay unavailable. Reuse one asset per revision with source, hash, licence, credits, coordinate frame and units. For B require ordered vertices, direction, verified timing-line origin distinct from grid start, measured path length and documented transform with independent control points and error checks. Version optional pit branches, sector gates and corner IDs/windows with their own evidence. Keep official length, path arc length and integrated vehicle metres separate.
2. Reuse the resolved Stage 4.1 selection and half-open UTC window. Require matching meeting, session, canonical entry, number and unique lap. Check adjacent lap timing, reject conflicting identifiers and withhold uncertain edges. Location lap membership is derived from time. Sort streams independently, preserve original UTC, deduplicate equal observations and invalidate conflicts. Record per-stream counts, edge support, gaps, valid time and joint support. Verify clock offset and drift before matching.
3. Start with exact UTC matches only. Evaluate linear XYZ interpolation at car UTC only between consecutive valid same-lap fixes on a continuous unambiguous segment. Trial ceiling 0.6 s per bracket pending real cadence and held-out error tests. Label estimates separately. Never extrapolate, fill dropouts, borrow across laps or equate speed coverage to location support.
4. For B assess all plausible segments using validated frame error, heading, elapsed time, feasible forward motion and along-path continuity. Require independent validation at crossings and parallel sections. Withhold ties, jumps, reversals, unsupported pit associations and ambiguous approaches. Unknown pit history proves nothing. Break and reacquire uniquely after gaps. Unwrap only at a verified forward timing-line crossing with a matching lap transition. Preserve separate lap IDs and partial ranges. No path stretching, racing-line claims or change to estimated-distance delta. Spatial delta needs independent validation.

**Timing evidence.** [Lap sector durations](https://openf1.org/docs/#laps) support derived transitions at approximate start plus S1 and plus S1 + S2 when timing is consistent. Only supported native brackets could yield individual estimated metres there. Neither those values nor mini-sector status or marshal markers establish physical timing gates. Require separately verified gates and versioned corner entry and exit definitions before 4.6. Labels and curvature alone cannot define windows.

### Proposed pilot only, separate approval required

After provider-use clearance and explicit approval, make at most **five sequential GETs** under `https://api.openf1.org/v1`, no retries or expansion. Target 2025 round 2 Chinese Sprint, Shanghai, 22 March UTC, Lewis Hamilton #44 lap 4. Resolve K from the first response to avoid guessing a key. Stop on ambiguity, mismatch, missing timing, known pit involvement or conflicting boundaries.

1. `/sessions?year=2025&country_name=China&session_name=Sprint` — verify unique session, event date, meeting and circuit keys.
2. `/drivers?session_key=K&driver_number=44` — verify the session entry.
3. `/laps?session_key=K&driver_number=44&lap_number>=3&lap_number<=5` — check neighboring boundaries, out-lap flags and sector timing. Set S to lap 4 start and E to the earlier of S plus duration and lap 5 start. Encode UTC ISO values L = S minus 0.6 s and U = E plus 0.6 s, including escaping any plus sign.
4. `/car_data?session_key=K&driver_number=44&date>=L&date<=U` — measure native times, speed support, gaps and body size.
5. `/location?session_key=K&driver_number=44&date>=L&date<=U` — measure XYZ validity, bytes, cadence, duplicates, nearest time offsets, exact matches, bracket coverage and edge losses. Context is diagnostic only. One lap cannot establish absolute accuracy, clock calibration, frame compatibility or pit discrimination.

An authorized offline extract with equivalent identities, timing and provenance can replace the pilot. For registration also obtain frame documentation and independent reference observations including problematic segments.

**Proposed limits.** Keep existing deadlines, throttling, two shared selected loads per process, sequential A/B, 64 windows, 32 normalized car traces and 300/15 s freshness. Retain 1 MiB before decode and 2,000 rows including context per car request. Apply the same limits independently to location. No full-session fetch. Pilot retains no cache. If justified later, use one optional selected-lap spatial response capped at 1 MiB and 2,000 points, at most 16 normalized entries keyed like the selected trace plus spatial schema revision, same freshness. No raw copies or pair cache. Serve approved geometry separately by revision and bind derived results to that revision. Keep catalog, trace, comparison and channels unchanged.

### Handoff and verification

**4.5** Keep charts primary in both availability states. Start with one credited, season-checked outline labelled as reference only, without a moving marker. Once registered, reuse `ComparisonCharts` cursor and range, keyboard/pointer controls and A/B selection. Resolve each side independently by native UTC. Interpolated comparison rows can lack UTC, so require a separately supported elapsed-to-time mapping or hide that marker. Use exact native event time for inspection. Never infer position from row index or percentage. Show only supported sectors and corners, keep zoom local, preserve accessible driver styling and hide diagnostics. **Stage 5** requires separately authorized multi-driver time coverage, a shared session clock, lap transitions, pit routes, interruptions and storage budgets. Running order and selected-lap interpolation cannot supply replay.

Assessment only on `stage2`. Git whitespace, protected tracked paths and all three SHA-256 baselines checked. Carry forward 179 backend and 84 frontend tests and the 4.3B build. No test rerun, browser, dataset acquisition, live requests, historical activation or ingestion.

## 4.4A | Targeted spatial feasibility pilot

**CONDITIONAL PASS.** One lap supports approximate time-linked inspection in the provider frame with explicit gaps. It does not establish complete progression, geographical registration or cross-driver alignment.

### Request record

[OpenF1](https://openf1.org/) identifies research and personal historical use, with [unauthenticated historical access](https://openf1.org/docs/). Limited to approved local non-commercial research. No raw data retained or published. No permission inferred for production, redistribution or public display. Five sequential GETs to `https://api.openf1.org/v1`, all HTTP 200, no retries or redirects. Waited 400 ms before each, with a 22 s shared budget, 4–6 s timeouts and 1 MiB body cap.

| Request (decoded filters, times UTC) | Outcome |
| --- | --- |
| `/sessions?year=2025&country_name=China&session_name=Sprint` | One Shanghai Sprint, 22 March 2025, meeting 1255, circuit 49, session 9993 |
| `/drivers?session_key=9993&driver_number=44` | One Lewis Hamilton entry |
| `/laps?session_key=9993&driver_number=44&lap_number>=3&lap_number<=5` | Laps 3–5, no out-lap flags. Pit history remains unverified. |
| `/car_data?session_key=9993&driver_number=44&date>=2025-03-22T03:08:32.625000+00:00&date<=2025-03-22T03:10:09.889000+00:00` | 364 rows, 61,015 bytes |
| `/location` with identical car query parameters | 366 rows, 46,758 bytes |

Lap 4 used [03:08:33.225, 03:10:09.289) UTC, duration 96.064 s. Lap 5 started 13 ms after that duration-based end. Lap 3's duration-based end was 45 ms after lap 4's approximate start. Membership derives from timestamps. Exclude ±0.6 s context from all in-lap analysis.

### Measured coverage

| Stream | Returned UTC span | In-lap count and UTC span | Interval ms, min / p5 / median / p95 / max | Supported in-lap time |
| --- | --- | --- | --- | --- |
| Car | 03:08:32.906–03:10:09.827 | 359, 03:08:33.546–03:10:09.107 | 159 / 160 / 240 / 400 / 880 | 92.441 s (96.23%) |
| Location | 03:08:32.733–03:10:09.874 | 361, 03:08:33.554–03:10:09.234 | 40 / 140 / 240 / 440 / 960 | 92.500 s (96.29%) |

No missing timestamps, identity mismatches, duplicate or conflicting timestamps, or nulls in XYZ or the six car channels. Unknown sampling schedule prevents an exact lost-row count. Percentiles use nearest ranked index on sorted values, rounded from p × (n−1). Sum adjacent in-lap intervals ≤0.6 s per stream. Their intersection covers 92.117 s (95.89%). Neither stream is complete.

| Unsupported gaps in elapsed seconds | First | Second | Third | Fourth |
| --- | --- | --- | --- | --- |
| Car | 20.962–21.842 | 38.921–39.761 | 71.041–71.721 | 82.562–83.282 |
| Location | 20.909–21.869 | 38.988–39.749 | 71.089–71.848 | 82.509–83.209 |

The location stream also lacks in-lap brackets in the first 329 ms and last 55 ms. Car edges lack 321 and 182 ms respectively. Context brackets both location edges within 0.6 s, but the car start bracket spans 640 ms. Under 4.1 this prevents lap-origin metres and therefore the 4.2 shared distance comparison for this selection. Elapsed-time inspection remains viable.

**Temporal compatibility.** Nearest in-lap location minus car timestamp ranged from −213 to +208 ms, median +7 ms. Absolute min / p5 / median / p95 / max was 7 / 7 / 67 / 172 / 213 ms. Of 359 car times, 0 matched exactly, 143 were within 50 ms, 257 within 100 ms and 325 within 150 ms. A valid surrounding location pair ≤0.6 s existed for 354 (98.61%). Withhold 0.321, 20.962, 21.842, 71.721 and 82.562 s even though nearest samples were close. These are bracket tests, without extrapolation, gap filling or clock correction.

All 11 observed brake-on changes across supported car intervals had a location bracket. Sector durations 25.776, 29.077 and 41.211 s imply transitions at 25.776 and 54.853 s, both bracketed, with nearest fixes 12 and 96 ms away. These support approximate event-time estimates only. No proof of physical timing gates, precise braking points or detection of changes inside gaps.

**Trajectory.** X ranged from −6747 to 5395, Y from −3626 to 7181 and Z from 139 to 210. No all-zero triples, repeated XYZ positions or stationary supported steps. Across 356 supported steps, XYZ chord length min / median / max was 18.97 / 132.86 / 451.85 native units. Cumulative XY and XYZ chords were 51,447.82 and 51,452.90 respectively. First and last in-lap fixes were 351.92 units apart with 384 ms of combined edge time missing. Context steps straddling the start and end measured 287.89 and 297.11 units, within the observed step range. Consistent with approximate closure, insufficient to identify a finish line or justify connecting laps.

On 351 complete location intervals entirely covered by supported in-lap car segments (91.440 s), summed XYZ chords were 50,750.38 units versus 5,090.11 m by trapezoidal speed integration clipped to the same intervals. Aggregate ratio 9.970 units/m, individual p5–p95 ratios 6.34–15.36. Pearson correlation between chord speed and interval-average car speed was 0.787. Motion looks coherent at a broad scale with considerable local variation. Do not adopt a scale, orientation, geographic transform or lateral interpretation from this result. [OpenF1 location limitations](https://openf1.org/docs/#location) apply.

### Shanghai asset and decisions

Pinned [julesr0y/f1-circuits-svg](https://github.com/julesr0y/f1-circuits-svg/tree/8bc9b046249926d738bc83078d5592ad8303b0ba) at `8bc9b046249926d738bc83078d5592ad8303b0ba`. [Metadata](https://github.com/julesr0y/f1-circuits-svg/blob/8bc9b046249926d738bc83078d5592ad8303b0ba/circuits.json) assigns `shanghai-1` to 2004–2019 and 2024–2026. [circuits/minimal/black/shanghai-1.svg](https://github.com/julesr0y/f1-circuits-svg/blob/8bc9b046249926d738bc83078d5592ad8303b0ba/circuits/minimal/black/shanghai-1.svg) has one styled path in a 500 × 500 viewBox. Venue latitude/longitude and the optional 24° display rotation supply no point correspondences, scale, travel order or timing anchor.

Credit julesr0y, Shanghai International Circuit, © 2026 f1-circuits-svg, link the source and [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/), retain [licence notices](https://github.com/julesr0y/f1-circuits-svg/blob/8bc9b046249926d738bc83078d5592ad8303b0ba/LICENSE) and identify modifications. The README credits OpenStreetMap, Wikipedia and Motorsport Magazine collectively. Confirm asset-specific lineage and [OSM attribution obligations](https://www.openstreetmap.org/copyright) before shipping. No import.

| Capability | Decision |
| --- | --- |
| A. Static Shanghai | Suitable illustration candidate pending provenance clearance. Start 4.5 with this credited reference only, preserving existing charts. |
| B. Approximate progression | Partial ordered native-frame segments only. Break at gaps and avoid whole-lap percentages or forced closure. |
| C. Time-linked positions | Promising for an elapsed-time cursor with separate observed and estimated states, subject to usage rights and clock validation. |
| D. SVG registration | Unsupported. Require documented frames, timing line, direction, independent landmarks and held-out error checks. |
| E. Sector and braking markers | Temporal brackets supported for this lap. Keep markers off the SVG until registered. |
| F. Animated replay | Deferred. Requires separate permission, multi-driver and multi-lap coverage, session clock, pit and interruption handling. |

Further validation requires separate approval. Check independent clock alignment and interpolation error on held-out observations, then another driver and lap with known timing-line and pit evidence before generalizing. No 4.5 implementation. Documentation only, historical reads still disabled by default. Git whitespace, protected paths and three hash baselines verified. Carry forward 179 backend and 84 frontend tests.

## 4.5 | Circuit reference map

**BLOCKED at asset clearance.** The candidate is Shanghai International Circuit, layout `shanghai-1`, with seasons 2004–2019 and 2024–2026 listed in the pinned metadata. The 2025 Chinese Sprint falls within that coverage. The asset is `circuits/minimal/black/shanghai-1.svg` at revision `8bc9b046249926d738bc83078d5592ad8303b0ba`. Its single styled path uses a 500 × 500 viewBox and supplies illustration only. [Pinned SVG](https://github.com/julesr0y/f1-circuits-svg/blob/8bc9b046249926d738bc83078d5592ad8303b0ba/circuits/minimal/black/shanghai-1.svg) · [Pinned layout metadata](https://github.com/julesr0y/f1-circuits-svg/blob/8bc9b046249926d738bc83078d5592ad8303b0ba/circuits.json)

The repository applies CC BY 4.0 with the notice © 2026 f1-circuits-svg. For a cleared import, credit julesr0y and the project, identify the Shanghai artwork, link the pinned source and licence, retain supplied notices and indicate changes when applicable. The licence covers rights the licensor can grant. [Pinned licence](https://github.com/julesr0y/f1-circuits-svg/blob/8bc9b046249926d738bc83078d5592ad8303b0ba/LICENSE) · [CC BY 4.0 legal code](https://creativecommons.org/licenses/by/4.0/legalcode.en)

The pinned README groups OpenStreetMap, Wikipedia and Motor Sport Magazine as sources for both drawings and metadata. The Shanghai SVG and its single initial commit carry no source-specific attribution. The record does not establish whether the outline was drawn from OSM, independently created, or adapted from third-party artwork. Motor Sport Magazine's terms restrict reuse of its illustrations and graphics, although the record does not show that the Shanghai drawing incorporates any. Clear the gate with asset-specific source and derivation details from the maintainer or equivalent documented evidence. If the path incorporates third-party artwork, establish the applicable reuse grant. [Pinned README](https://github.com/julesr0y/f1-circuits-svg/blob/8bc9b046249926d738bc83078d5592ad8303b0ba/README.md#sources) · [Motor Sport Magazine terms](https://www.motorsportmagazine.com/terms/)

If the path comes from OSM, a display-only SVG generally fits the OSM Foundation's Produced Work guidance. Credit © OpenStreetMap contributors with a link to its copyright page as applicable. Check ODbL obligations for any underlying derived geographic database separately, including offering the database or alterations where required. The SVG artwork licence and the geographic database licence govern different material. [OSM copyright and attribution](https://www.openstreetmap.org/copyright) · [OSMF Produced Work guidance](https://osmfoundation.org/wiki/Licence/Community_Guidelines/Produced_Work_-_Guideline)

**Delivered scope.** Documentation only, with zero circuit illustrations enabled. After clearance, bind the pilot to the exact circuit and compatible event or season, then add a compact credited reference outline to the Telemetry workstation. Keep charts as the default and retain shared selections and native event inspection. The outline has no validated telemetry positions, timing gates or corner locations.

**Native-coordinate alternative.** A separate elapsed-time view could draw authorized OpenF1 XY fixes in the provider frame. Require runtime location-data rights, validated timestamp matching, separate spatial coverage, gaps and unavailable positions left visible, and a common frame verified before comparing drivers. Reuse the selected-lap request budget and assess the proposed limit of 2,000 rows and 1 MiB per bounded location response, two shared selected-load slots and a bounded normalized cache. Stage 4.5 adds no retrieval or raw observation storage.

**Stage 4.8.** Stage 4.4A measured a 640 ms car bracket at lap start, exceeding the 600 ms rule and leaving lap-origin estimated metres unavailable. Keep that limit provisional. Compare independent car and location gap distributions across authorized sessions, evaluate held-out interpolation errors and check the effect on lap edges and event coverage before deciding whether to change either threshold.

**Stage 4.6.** Spatial corner comparisons require validated layout progression and independently supported corner windows. Until then, keep comparisons to existing elapsed-time channel events and supported timing references.

**Verification.** Git whitespace, protected tracked paths and all three protected SHA-256 baselines passed. Carry forward 179 backend tests, 21 offline API contracts within that baseline, and 84 frontend tests. Carry forward Stage 4.3B bundle sizes in minified/gzip kB: entry 708.44/202.04, Telemetry 27.27/9.47 and Channel Analysis 9.68/3.62. Assessment only, with no test or build rerun.

## 4.5A | Native spatial telemetry backend

**PASS offline.** Interactive circuit visualization is a core deliverable. Use the selected driver's approximate OpenF1 positions directly in their native frame. This replaces the planned external illustration for this view. No artwork, registration, pilot reconstruction, historical ingestion or frontend changes. Live spatial retrieval remains off pending permission.

### Request and response

`GET /api/engineering/telemetry/{round_no}/trace?season=2025&session=sprint&driver=Lewis%20Hamilton&lap=4&representation=spatial`

The existing season, race/sprint, driver and lap selection rules apply, including fastest and fast. Only server startup with `OPENF1_SPATIAL_ENABLED=1` opts in. Leave unset in production. The disabled response is HTTP 200 with `available=false`, `reason=spatial_disabled`, an unresolved request profile and empty samples. It returns before catalog or provider access. The provider also rejects disabled, ingestion and unbounded location calls. No other representation requests locations.

- Season, round, race, session and meeting_key identify the event. The existing channel `lap` profile includes requested and selected lap, driver, team, number, session key, recorded duration, approximate UTC boundaries, pit status and car coverage when known. A resolved window can survive missing car data. Other spatial miss reasons are `selection_unavailable` and `location_unavailable`. Existing selection validation errors still apply.
- `available` requires at least one valid XY observation. An isolated fix supports point inspection only. `coordinates` defines native XYZ with unspecified units and independent spatial and car gap limits. `bounds` gives min_x, max_x, min_y and max_y over valid in-lap observations. Never assume metres, geographic orientation, track width, lateral accuracy or surveyed geometry.
- `samples` is a single sorted union of in-lap UTC timestamps from both streams. Each row has `utc`, `elapsed_s`, `position` (x, y, z, status), `break_before`, speed, throttle, brake, gear, rpm, drs, `car_status` and nullable `estimated_distance_m`. Status is native, interpolated or unavailable. The shared car status applies to each non-null channel. Null always means unavailable, and distance is always an estimate. No second analytical payload.
- `coverage` gives native XY count, first and last supported offsets, supported seconds and percentage of `window_s`, and joint time with car timestamp support. Joint time does not guarantee every channel. See `lap.coverage` for channel counts and speed integration. Keep `diagnostics` (including duplicate, conflict and invalid counts), provenance and technical thresholds out of the dashboard.

### Evidence and synchronization

Reuse the unique session, driver entry and lap window. Request /location for that session and number with lower and upper UTC date filters at the window edges. Enforce [start, end) locally. Require session and number, reject conflicting meeting or lap identifiers and discard unzoned dates. Location needs no adjacent-lap context. Retain existing bounded car context for analytical boundary calculations. Elapsed zero is always the approximate provider lap start. Without a timed window the selection is unavailable. Never reset zero at the first fix or infer positions from speed.

Deduplicate by UTC at microsecond precision. Keep finite JSON numbers including zero. Missing or disagreeing X or Y interrupts the path. Uncertain Z alone leaves XY usable. Prefer exact matches. Interpolate linearly only between consecutive valid fixes at most **0.6 s** apart, a provisional spatial limit independent of the car limit. No extrapolation, gap filling or automatic closure. Spatial coverage sums supported native intervals independently of car data.

For car brackets up to 0.6 s, require both readings per channel. Interpolate speed, throttle and RPM linearly. Hold the earlier brake, gear and interpreted DRS state until the next observation. DRS remains unsupported from 2026. Use partial trapezoidal integration only where lap-relative distance remains supported. A failed start bracket, such as the 640 ms pilot bracket, leaves elapsed and position inspection intact.

`events` reuses channel event IDs and timestamps. Throttle and gear points and both brake and DRS interval endpoints carry a position status. Only transition reasons identify observed changes. Preserve elapsed inspection when a marker is unavailable. `sectors` uses start plus S1 and S1 + S2 inside the window. Require three positive splits summing to recorded duration within 3 ms for rounding, no timing conflict and no known pit involvement. These timing-derived associations establish neither physical gates nor absolute spatial accuracy.

### Resource limits and verification

Share the two selected-load slots, provider throttling and 22 s request scope. Reuse the 64 windows and 32 normalized car traces. The separate 16-entry normalized location cache includes revision, selection, meeting, exact bounds and schema version. Success freshness 300 s, miss recovery 15 s. Bypass raw location caching. Reject provider bodies above 1 MiB before decoding and more than 2,000 rows before sorting, without truncation. Temporary body bytes plus a sentinel byte, decoded JSON, scoped rows, grouping, channel analytics, up to 4,000 merged timestamps, event associations and serialized responses still allocate memory. Provider caps do not bound total process memory or serialized API size.

Offline PASS on stage2. 13 new spatial tests within 39 telemetry tests, 21 existing API contracts and 192 total backend tests. Isolated identity, planner and builder imports with site packages disabled, spatial and historical defaults, Git whitespace, protected tracked paths and all three documented SHA-256 baselines passed. Carry forward the unchanged frontend's 84 tests and Stage 4.3B production entry 708.44 kB minified / 202.04 kB gzip with the existing chunk warning. Combined count 276. No live or browser checks.

### Stage 4.5B handoff

1. Integrate a responsive SVG trajectory into the Telemetry workstation. Keep the visual-first layout, season-specific styling, accessible keyboard and pointer controls, progressive disclosure and ordinary charts when spatial data is disabled or missing. Reuse selection, cancellation, deduplication and URL recovery.
2. Fit XY bounds with equal axis scale and padding. Handle zero spans and isolated points. Start a new open subpath on every break_before, skip unavailable fixes, hide the marker across unsupported time and keep gaps visible. Never join the final and first points.
3. Drive a moving marker, play, pause, speed controls, scrubbing, local zoom and bidirectional chart/map cursor linking from elapsed seconds. Use only adjacent supported brackets with the same interpolation and hold rules. Preserve zero, leave null channels uncoloured, and distinguish estimated readings. Keep all interaction local after loading.
4. Support speed and throttle colouring, brake highlighting, selectable recorded events and explicitly timing-derived sector markers. Keep unsupported events selectable by time. Show concise approximate-position limitations. No physical corner labels, automatic event matching or cross-driver overlays.

Before live use, obtain applicable provider access, retention, display, redistribution and production permissions. Separately validate clocks and drift, cadence, held-out interpolation error, edges, pit evidence, gaps, event coverage and production resource behaviour across authorized laps and sessions. Cross-driver work additionally needs verified common frames, compatible timing origins and independent support on each side. Selected laps do not establish race replay.

## 4.5B | Interactive circuit map and selected-lap replay

**PASS offline on stage2.** Nerd Mode → Telemetry opens Synchronized charts by default. Channel Analysis remains available. The lazy Circuit Replay view reuses both driver profiles, season imagery and validated lap selectors. Choose A or B to follow one lap in its own frame. The active view, side, colour mode, camera, playback and event filters are local. Existing deep links and pending selection recovery are unchanged. The permanent [Fastlytics reference](#stage-5--permanent-product-direction-for-historical-race-replay) below guides future functionality and UX only. The implementation uses our own UI and the Stage 4.5A API.

### Loading and permission gate

TanStack Query subscribes to the trace with `representation=spatial` only during replay with a catalog-ready selection. The key includes season, round, session, driver, lap and representation. The request forwards cancellation, shares in-flight work and carries no previous selection placeholder. Successful results stay fresh for 300 s, misses for 15 s with recovery on reuse. Inactive spatial entries expire after five minutes. No polling, automatic retry, focus or reconnect fetch. A disabled response gives a short status. Legacy responses and HTTP 404/422 stay local to replay. Where locations are missing but timed car rows remain, the HUD, charts and timed events still work. There is no substitute geometry.

Server opt-in remains `OPENF1_SPATIAL_ENABLED=1`, off by default. No deployment changes or live access. The frontend cannot enable it. Playback, speed changes, seeking, map colouring, event filtering and camera controls use the loaded result.

### Map, clock and linked inspection

- A padded, uniform XY scale centres the native bounds and reverses Y for SVG display. The same camera projects the path, A/B-coloured driver abbreviation and event pins. Drag or use pan buttons after zooming. Keyboard controls include +/−, arrows and Home for reset. The responsive view pairs the map and playback controls with prominent live readings, compact elapsed-time charts and an event inspector. Keep diagnostics out of the UI.
- Open SVG strokes stop at unavailable positions and every `break_before`. Isolated fixes remain points. Speed and throttle use colour bands based on the mean of adjacent supported readings, with legends through 320+ km/h and 100%. Brake uses the earlier binary state with both ends supported. Missing channel segments are thin dashed grey. Neutral shows only the path. This is approximate location evidence with unknown scale and orientation.
- The reusable monotonic clock starts paused. Play advances by elapsed wall time multiplied by 0.5×, 1×, 2×, 5× or 10×. A rate change accounts for the previous rate up to that instant. Restart returns to the first timeline time. The range spans samples and associated event times without shifting provider elapsed zero. Scrubbing and observation steps pause for inspection. The clock stops at the endpoint and on page hiding. Selection changes remount the player. Cleanup cancels animation frames and removes listeners. Reduced motion suppresses decorative control movement.
- One elapsed cursor drives marker, HUD, charts and event context. Exact timestamps use server readings. Between consecutive supported rows, the display animates XYZ, speed, throttle, RPM and independently supplied distance estimates. It holds brake, gear and DRS until the next reading. Respect separate spatial and car gap limits, nulls and native/interpolated status. No client stream matching, distance integration or extrapolation. DRS is omitted from 2026. Earlier activation is distinct from eligibility. The API normally supplies only activation on samples, so show eligibility only with explicit raw code 8 evidence.
- Chart clicks, drags and keyboard steps update the same cursor. Map picks test supported segments and snap to an observation. Multiple nearby passages or overlapping event pins offer a choice. Show the comparison action only at a paused server row with supported estimated distance and a matching session, driver and lap in the loaded comparison range. Reuse the existing supported speed cursor and retain chart zoom. Elapsed time alone never aligns drivers.
- Brake and DRS interval endpoints with observed transitions retain their backend ID and edge. Throttle and gear changes retain their IDs. Sector markers use timing estimates. Filters, a time-ordered menu and previous/next controls support simultaneous events and time-only inspection. No inferred corners, physical gate claims or event pairing.
- Binary time lookup, memoized projected points, batched paths by colour, static chart paths and a separate cursor avoid per-frame dataset scans or path reconstruction. Hit testing runs on deliberate picks. No new dependencies. The clock, controls, time lookup, viewport projection, gap handling and event navigation can support Stage 5.

### Offline verification and 4.5C

15 focused replay tests passed within 99 frontend tests including Stage 1.8 recovery. A Node server-rendering smoke check used the existing offline API harness with fictional locations for enabled and disabled responses. Carry forward 192 backend tests including 21 offline API contracts. Combined 291. Git whitespace, protected tracked files and all three protected SHA-256 baselines passed. One Vite production build passed with the existing entry chunk warning.

| Production bundle | Minified kB | Gzip kB |
| --- | ---: | ---: |
| Entry JS | 708.90 | 202.09 |
| Lazy Telemetry JS | 28.25 | 9.74 |
| Lazy Channel Analysis JS | 9.68 | 3.62 |
| Lazy Circuit Replay JS | 21.65 | 8.17 |
| Lazy Circuit Replay CSS | 6.31 | 2.05 |

No browser, visual or live verification. **Stage 4.5C** requires explicit permission for real-data access and applicable retention, display, redistribution and production uses. Validate clock drift, cadence, held-out interpolation error, lap edges, gaps, pit evidence, event timing and resource use on authorized observations. Check real interaction, accessibility and responsiveness separately. Before any cross-driver overlay, verify shared layout and native frame, direction, units, compatible timing origins and independent coverage across drivers and laps. Keep the single-lap scope until that evidence exists.

## 4.5C | Real-data spatial integration and cross-driver validation

**Conditional pass on stage2.** Both selected laps support interactive, approximate elapsed-time inspection. The two trajectories are consistent with a common native frame. This is one Sprint, two Ferrari drivers and one lap each. Physical corners, independent registration and race replay remain unverified.

### Access and isolation

[OpenF1's Community access and FAQ](https://openf1.org/) describe personal historical access, non-commercial research and limits of 3 requests/s and 30/min. Used the full authorization for eight sequential unauthenticated GETs to `https://api.openf1.org/v1`. All returned HTTP 200 in 9.609 s total, including 400 ms waits before each. Used the project limiter, shared 22 s scope, 4 s metadata and 6 s lap/trace timeouts, 1 MiB body and 2,000 row caps. No redirects, retries, other data requests or ingestion. Verified 2025 China Sprint, circuit 49, session 9993, meeting 1255 and both driver numbers and names before traces.

| GET order, all scoped to session 9993 | Rows | Body bytes |
| --- | ---: | ---: |
| 1. sessions | 1 | 356 |
| 2. drivers | 20 | 8,315 |
| 3–4. laps 3 through 5, Hamilton 44 / Leclerc 16 | 3 / 3 | 1,408 / 1,406 |
| 5–6. Hamilton car_data / location | 364 / 366 | 61,015 / 46,758 |
| 7–8. Leclerc car_data / location | 366 / 369 | 61,535 / 47,139 |

Used the service's `_lap_window` and URL-encoded comparison keys and UTC offsets. On 22 March 2025 the lap 4 windows were [03:08:33.225, 03:10:09.289) and [03:08:38.563, 03:10:14.818) UTC respectively. Duration determined both ends, 13 and 7 ms before the next starts. Pit status unverified. For each driver both downloads used the same bounded car window with ±0.6 s context. The in-memory adapter checked the service's exact filters and returned only the unpadded window for location. Production applied half-open membership.

With outbound access blocked, FastAPI TestClient exercised `GET /api/engineering/telemetry/2/trace` with season 2025, session sprint, full driver name, lap 4 and representation spatial. Used the existing season snapshot, empty Jolpica results and the eight responses in place of broader provider queries. The catalog saw only the two bounded lap sets. Session and driver resolution, normalization, caches, analytical calculations, spatial synchronization and serialization ran through application code. No live catalog, fastest-lap validation or production latency claim. Only the isolated process opted in. Raw data and API bodies stayed in memory and were discarded.

### Actual responses and replay

| Result | Lewis Hamilton | Charles Leclerc |
| --- | ---: | ---: |
| HTTP / selected lap / window s | 200 / 4 / 96.064 | 200 / 4 / 96.255 |
| TestClient wall ms / JSON bytes / local gzip bytes | 66.48 / 240,045 / 31,798 | 41.98 / 240,424 / 31,592 |
| Strictly increasing UTC and elapsed rows | 720 | 724 |
| Position native / interpolated / missing | 361 / 354 / 5 | 363 / 357 / 4 |
| Car native / interpolated / missing | 359 / 356 / 5 | 361 / 356 / 7 |
| Rows with XY and all six channels | 710 | 713 |
| Spatial / joint supported seconds | 92.500 / 92.173 | 92.760 / 92.341 |
| Rows with estimated distance / last supported s | 155 / 20.962 | 116 / 15.624 |
| Brake transitions / throttle / gear / DRS located | 21 / 20 / 36 / 0 | 18 / 15 / 42 / 0 |
| Timing-derived S1 / S2 ends, elapsed s | 25.776 / 54.853 | 25.893 / 54.919 |
| Node preparation ms / path runs / segments | 8.23 / 5 / 710 | 3.43 / 5 / 715 |
| Segments missing channel colour | 5 | 7 |

Single local measurements in table order. Backend includes test transport and serialization, excludes upstream I/O. Second request shares catalog state. Gzip was measured locally. Node timings cover model, projection, path preparation for three modes and six chart paths after parsing. No duplicate or conflicting timestamps, invalid XY or missing native channel values. All 77 and 75 navigable channel changes and all four split times had interpolated XY. One Hamilton brake interval ended at a gap without a location or observed release. No DRS transition to test. Sector estimates support timing inspection only.

**Correction to 4.4A.** Hamilton's current car observations include offsets −319, −79 and +321 ms. The adjacent start bracket spans **400 ms**. The earlier 640 ms pair skips the middle reading. The cause of the earlier discrepancy is unknown. Current joint support is 92.173 s, confirmed by intersecting native support intervals. Neither driver has complete distance. In a separate control, withholding only −79 ms recreated the 640 ms bracket. The production builder marked the origin unsupported and returned zero distance estimates. Spatial support and elapsed replay survived unchanged. This control is separate from both measured API responses.

**Node pass.** Streamed both JSON bodies to existing replay helpers. Checked uniform projection with inverted Y at 800 × 460, padded bounds, map picks, clock advance, seeking, stepping, stopping, all rows and adjacent midpoints, HUD formatting and held states. Speed, throttle and brake used 7, 6 and 2 bands respectively on each path. Missing readings used grey. Event navigation and marker agreement passed for all 79 / 77 entries. The distance-free control also passed.

- Hamilton starts at 0.321 s with car only, first XY at 0.329 s. Leclerc starts at 0.091 s with XY only, first car at 0.143 s. Both mid-laps (48.032 and 48.1275 s) had interpolated markers and HUD without distance. Last fixes at 96.009 and 96.031 s had unavailable car readings. No extrapolation to zero or the finish.
- Hamilton's four XY gaps span 20.909–21.869, 38.988–39.749, 71.089–71.848 and 82.509–83.209 s. Leclerc's span 15.571–16.531, 33.650–34.411, 65.751–66.510 and 77.171–77.871 s. Gap midpoints had neither marker nor readings. Car support was checked independently.
- **Low severity numerical defect.** One Hamilton and four Leclerc interpolations between equal 100% throttle readings produced `100.00000000000001`. HUD rounding and colour bands handled it. A narrow follow-up can return `a` for equal non-null endpoints in `telemetry_spatial._linear` with a synthetic constant-value test. No functional blocker, source fix or threshold change here.

### Clock and interpolation evidence for 4.8

Native in-lap interval min / p5 / median / p95 / max in ms was 159 / 160 / 240 / 400 / 880 for both car streams and 40 / 140 / 240 / 440 / 960 for Hamilton location (439 p95 for Leclerc). Nearest location minus car time ranged from −213 to +208 ms with median +7 ms and no exact matches for either driver. Absolute median / p95 were 67 / 172 and 53 / 168 ms. At 0.6 s, location brackets supported 354/359 and 357/361 car times. Car brackets supported 356/361 and 356/363 fixes. These offsets cannot establish drift, latency or absolute accuracy.

Sensitivity uses the same candidate limit for both streams in an offline interval comparison. Sum adjacent supported in-lap intervals, intersect for joint coverage, divide by the lap window. Gap counts exclude edges. Withhold each interior fix separately, require the full remaining bracket to qualify and compare linear XY with the withheld fix in native units. Used production bracket and interpolation helpers, including the actual position resolver at 0.6 s. Percentiles use rounded index p × (n−1).

| Driver / limit s | Car / XY / joint % | Car / XY gaps | Held-out n | XY residual median / p95 / max |
| --- | --- | --- | ---: | --- |
| 44 / 0.4 | 90.15 / 84.74 / 79.45 | 17 / 29 | 75 | 3.14 / 44.82 / 54.54 |
| 44 / 0.6 | 96.23 / 96.29 / 95.95 | 4 / 4 | 272 | 10.27 / 62.58 / 96.50 |
| 44 / 0.8 | 97.69 / 98.60 / 97.59 | 2 / 1 | 345 | 16.10 / 76.08 / 116.19 |
| 44 / 1.0 | 99.48 / 99.60 / 99.47 | 0 / 0 | 355 | 16.10 / 75.47 / 116.19 |
| 16 / 0.4 | 90.59 / 85.32 / 80.10 | 16 / 28 | 75 | 3.16 / 47.67 / 78.12 |
| 16 / 0.6 | 96.20 / 96.37 / 95.93 | 4 / 4 | 273 | 8.89 / 71.78 / 157.02 |
| 16 / 0.8 | 97.66 / 98.68 / 97.58 | 2 / 1 | 347 | 13.60 / 78.90 / 157.02 |
| 16 / 1.0 | 99.45 / 99.67 / 99.45 | 0 / 0 | 357 | 13.79 / 78.86 / 157.02 |

These residuals measure consistency with sampled locations. The eligible populations differ. Longer limits bridge common outages and admit larger residuals. Keep both 0.6 s limits provisional. Revisit with independent clock evidence, more authorized samples, edge and pit cases, browser interaction, memory and retention measurements in 4.8.

### Native frame and decisions

| XY evidence in native units | Hamilton | Leclerc |
| --- | ---: | ---: |
| X range | −6747 to 5395 | −6748 to 5402 |
| Y range | −3626 to 7181 | −3626 to 7189 |
| Z range | 139 to 210 | 139 to 210 |
| Supported XY chords / sum | 356 / 51,447.82 | 358 / 51,577.48 |
| Step min / median / max | 18.97 / 132.85 / 451.85 | 9.85 / 133.60 / 541.72 |
| First to last fix separation | 351.92 | 248.36 |

Similar extents and open-path lengths suggest compatible scale. First observed fixes were 192.09 units apart across drivers, last fixes 88.53. Headings over the first and last three fixes differed by less than 0.5° respectively. Edge sampling differs. Leave paths open. The four gaps per stream dominate continuity breaks. Large supported steps remain approximate.

Compared each native XY fix to the nearest point on the other driver's supported segments without transforms or elapsed-time pairing. Required connected neighbours on both sides of the source fix and target segment. Excluded competing passages over 2 s away on the target path within 150 units of the best distance. Compared centred headings across those neighbours. These are exploratory ambiguity checks, with no physical calibration.

| Direction | Retained | XY separation median / p95 / max | Heading difference median / p95 |
| --- | ---: | --- | --- |
| 44 → 16 | 331/361 | 0.63 / 4.14 / 10.34 | 0.69° / 6.97° |
| 16 → 44 | 330/363 | 0.65 / 4.29 / 11.55 | 0.79° / 7.43° |

Nearest passages progressed in order with no reversed headings. This supports common shape and direction. A common provider path could also explain the tight agreement. Separation measures proximity to a sampled path, with no evidence for precise lateral offsets, actual racing lines, physical gates or independently validated registration.

Lap starts differed by 5.338 s. Within 90.726 s of overlapping UTC, all 340 car timestamps and 342 location timestamps matched their respective stream across drivers. Simultaneously supported XY covered 87.400 s. All four gaps per stream coincided in UTC across drivers. This supports a future approximate two-marker feasibility task on a shared session clock. Preserve per-driver gaps, including simultaneous outages. Verify other teams, sessions, lap transitions, clocks, pits, interruptions and rights before extending to Stage 5 race replay.

**4.6 recommendation.** Keep interactive circuit visualization central. Limit work to supported, explicitly labelled elapsed or event windows and timing-derived sector inspection. Require independently verified, versioned physical boundaries and comparable lap evidence before corner comparisons. No automatic matching by equal elapsed time. Retain the Stage 3 visual direction and permanent Fastlytics reference below.

### Local manual testing after separate clearance

A new session needs fresh provider permission and request authorization. Normal startup and navigation can load broader catalogs, session laps, comparison data and other providers. The eight-request allowance is exhausted. Avoid `run-local.ps1` for this check because it installs requirements, rebuilds the dataset and stops listeners. Use two PowerShell terminals from the repository root with existing dependencies and free ports.

```powershell
Set-Location .\backend
$env:OPENF1_SPATIAL_ENABLED = '1'
.\.venv\Scripts\python.exe -m uvicorn app.main:app --host 127.0.0.1 --port 8000
```

```powershell
Set-Location .\frontend
$env:VITE_API_BASE = 'http://127.0.0.1:8000'
npm.cmd run dev -- --host 127.0.0.1 --port 5173
```

Open [the local lap selections](http://127.0.0.1:5173/?mode=engineering&workspace=telemetry&season=2025&round=2&session=sprint&compareADriver=Lewis+Hamilton&compareALap=4&compareBDriver=Charles+Leclerc&compareBLap=4) or choose Nerd Mode → Telemetry → 2025 → China round 2 → Sprint. Select Hamilton A and Leclerc B, both lap 4, then Circuit Replay and switch sides. Stop both with Ctrl+C. Run `Remove-Item Env:OPENF1_SPATIAL_ENABLED -ErrorAction SilentlyContinue` in the backend terminal before restarting without opt-in.

**Verification.** Documentation only. Git whitespace, protected tracked paths and all three SHA-256 baselines passed. Default spatial trace returned `spatial_disabled` and the historical dataset root was disabled. Carry forward 192 backend and 99 frontend tests (291 combined) and prior minified/gzip JS kB of 708.90/202.09 entry and 21.65/8.17 lazy Circuit Replay. No regression or build rerun, browser, visual verification, server launch, retained provider fixture, production enablement or redistribution.

## 4.6 | Interactive sectors and event windows

**PASS offline on stage2.** Nerd Mode → Telemetry → Sectors reuses the driver profiles and independent lap selectors. Synchronized charts remain the default. Spatial access and historical integration remain disabled by default.

### Selected-lap contract

`GET /api/engineering/telemetry/{round_no}/trace?season=2025&session=sprint&driver=Lewis%20Hamilton&lap=2&representation=channels` adds two summaries to the 4.3A response. No new route, query parameter, full trace, derived cache or provider request type. Selection, freshness, concurrency, observation and transport limits remain in force. A selection with unusable bounds keeps its recorded evidence on the short miss TTL and skips car retrieval. Other representations retain their existing availability rules.

- `sector_timing` contains `source` (openf1_laps), `approximate_origin`, `sum_s`, nullable `consistent`, `tolerance_s` and three ordered `sectors`. Each has `duration_s`, `start`, `end` and `metrics`. Window points carry `utc`, `elapsed_s` and nullable `estimated_distance_m`. Unsupported windows have null points and metrics. Recorded values can remain available when channel `available` is false.
- Each brake, throttle and gear entry in `channels[key].events` keeps its ID and native event fields and adds `window` with `start_s`, `end_s` and `metrics`. Use one second before and after the supported interval or change, clipped to the selected lap. Context can cross a sector edge. Partial braking still ends at its last supported observation. No automatic pairing.

### Timing and coverage

Use the uniquely selected provider session, driver number and lap. Preserve each positive finite OpenF1 duration_sector_1 through duration_sector_3 independently. Never subtract to infer a split. Keep `lap.recorded_lap_s` separate. Sum only three valid readings. Compare only with a recorded duration, using the same inclusive 3 ms rounding allowance as spatial markers. Session Insights retains its separate eligible-lap policy. Recorded B minus A is local to corresponding valid observations in the same session, including ties. It is independent of the estimated-distance cumulative time delta.

Start at the approximate provider lap UTC origin. Advance only through valid preceding splits. Withhold windows for unsupported bounds, known pit excursions, conflicting lap timing or inconsistent sums. A partial set must leave room for missing durations. Internal transitions must precede the selected end. Clip a rounding overrun at the recorded finish only within tolerance. Never move an edge to the nearest sample. Integrate supported native speed brackets only where continuous origin distance exists. Elapsed windows survive distance gaps.

- Speed `min` and `max` use actual readings in the half-open window, including isolated values. `mean` is the integral of linearly varying km/h over clipped valid intervals divided by speed `valid_s`. No supported time means null mean.
- `brake`, `throttle`, `gear` and `drs` map observed states to seconds, or null without supported time. Reuse native runs, supported lap-edge context and the earlier state until the next reading. Intersect each interval with the window independently. Missing endpoints and gaps over 0.6 s contribute nothing. The sum per channel gives its covered seconds. Divide state seconds by that sum for percentages. An absent state within covered time contributes zero.
- Brake on/off describes application. Throttle off is ≤2%, full ≥98%, partial between. Gear includes recorded neutral. DRS uses interpreted active/inactive states, excludes unknowns and remains unsupported from 2026. No metric differences across unequal coverage, ability rankings or causal claims.

### Local inspection and replay

Choose S1, S2 or S3 for quicker-side highlighting, lap and sum checks, separate elapsed ranges, constructor colours, coverage bars and an event picker per lap. Include overlapping brake intervals and in-window pedal and gear transitions. Channel Analysis also exposes the same event context on demand. Charts link to the nearest supported comparison cursor inside the current range. Replay links require a fresh cached spatial selection with matching lap identity, UTC, elapsed time and supported timing-derived position. Open paused at the marker. Sector selection requires no location request. The existing spatial response retains its stricter three-split requirement.

Equal interpolation endpoints now return the original value exactly. A throttle regression reproduces the 100.00000000000001 case and checks that an invalid 101 reading stays unavailable. Car and spatial thresholds remain independently 0.6 s.

### Offline verification and Stage 4.7

Passed 47 focused backend telemetry tests, 38 focused frontend telemetry tests and all 21 existing offline API contracts. Full suites passed 200 backend and 105 frontend tests, 305 combined. One Vite production build passed with the existing large entry warning. Git whitespace, protected paths and all three documented SHA-256 baselines passed. No live requests, browser or visual verification.

| JavaScript | Minified kB | Gzip kB |
| --- | ---: | ---: |
| Entry | 708.91 | 202.10 |
| TelemetryWorkstation | 29.10 | 9.99 |
| SectorAnalysis | 3.68 | 1.71 |
| WindowMetrics | 2.74 | 1.33 |
| ChannelAnalysis | 9.97 | 3.75 |
| CircuitReplay | 17.66 | 6.71 |
| Shared replayDisplay | 4.51 | 2.06 |

Replay plus its extracted display module totals 22.17 / 8.77 kB before cache reuse. Stage 4.7 can assess descriptive profiles with comparable clean laps and context. Unverified pit status cannot establish eligibility. Physical corner analysis remains deferred pending independently verified boundaries. Preserve the permanent Stage 5 Fastlytics reference below.

## 4.7 | Descriptive multi-lap Driver Profiles

**Offline PASS on stage2.** The catalog supplies lap numbers and fastest timing, sometimes from Jolpica. It cannot establish comparable clean laps. A cold OpenF1 selection can resolve the exact session and entry, request that driver's lap metadata and then request bounded car data. A batch of ten cold traces cannot be assumed to fit one 22-second scope. Keep five slots per driver, one explicit Load at a time in the profile, with no automatic picks, queue, prefetch or additional client retries. No live throughput claim.

### Selection and evidence

- Choose numbered laps in ascending order from the same season, round and race or sprint. Skip openings, duplicates and known exclusions. Pending and failed choices occupy slots until resolved or removed. A repeated driver shares one set. Removing and reloading a miss respects cache freshness. The sample lives in the mounted workstation. Only explicit navigation changes the inspected lap in the existing URL selection.
- The existing channels response adds nullable `lap.eligibility` and `lap.speed_kmh`. Race Pace and telemetry share provider timing and flag normalization. Apply Stage 3.2 Timing Only to each resolved row, including next-lap pit exit evidence. Require positive recorded time, a usable trace window, no boundary conflict or reported excursion, exact driver name and selected lap, stable driver number and provider session key. Unsupported or older responses remain unavailable. A trace with missing individual channels can still supply timing.
- Representative labels require affirmative per-lap Stage 3 evidence including quality, pit clearance, full green and known conditions. Timing Only can include unknowns. This is no session-wide Representative or Clean Stint selection. Non-invalidated cached Timing Only Race Pace and Tyre Performance results can veto exclusions. Match by session tuple, driver and lap. Use OpenF1 tyre context including compound, stint and age at lap start where present, with cached strategy fallback. Jolpica pace can supply exclusions. These caches do not supply profile durations or telemetry. No extra pit, weather or stint requests.

### Metrics and interaction

Lazy Driver Profiles reuses the portrait lineup, team identity and A/B colours. Load, remove, inspect one lap or return to all loaded observations. Switch channels locally. Open the inspected lap in synchronized charts, Channel Analysis, Sectors or Circuit Replay under their usual request and availability gates. Opening profiles and metric changes initiate no trace retrieval.

- Sum native exposure seconds by state and divide by summed valid seconds **for that channel**. Show supported laps and covered seconds. Sum observed brake onsets and gear up/down transitions. Keep neutral and zero exposure. Preserve throttle thresholds and DRS through 2025. Mixed throttle definitions suppress pooling. Counts and durations are sample totals and can scale with sample size.
- Use medians of native per-lap speed minima, sample means and maxima in km/h. Lap and sector strips show recorded seconds, median and local range independently. Five valid timings enable linear IQR (fourth minus second ordered value). No consistency ranking. No aligned chart samples enter calculations.
- Matched channel coverage requires the same provider session, compatible driver identities, complete channel coverage across both selections, matching throttle thresholds where applicable and no known dry/wet mix. Otherwise read summaries independently. Same constructor and tyre context do not control fuel, traffic, weather or tyre effects. No causal, corner, line or ability inference.

### Resources and verification

Explicit TanStack fetches share the numbered channels key and retain compact summaries in the profile. Existing selected-trace limits remain two concurrent loads, 64 cached windows, 32 normalized car traces, 300-second successes and 15-second misses, 2,000 observations and 1 MiB per car response. Existing provider throttling and 22-second request deadlines remain. No aggregate endpoint or ingestion. Historical integration and `OPENF1_SPATIAL_ENABLED` remain off by default.

Passed 202 backend tests including 21 offline API contracts, 113 frontend tests including URL recovery, 315 combined. Added two backend and eight frontend tests. One Vite build passed with the existing entry warning. Git whitespace, protected tracked paths and the three SHA-256 baselines passed. No live, browser or visual verification.

| Bundle | Minified kB | Gzip kB |
| --- | ---: | ---: |
| Entry JS | 709.04 | 202.15 |
| TelemetryWorkstation JS | 29.96 | 10.23 |
| DriverProfiles JS | 11.53 | 4.58 |
| DriverProfiles CSS | 0.96 | 0.47 |

Other listed 4.6 telemetry JS sizes are unchanged. Stage 4.8 priorities are entry chunk cost, retained channel event windows and query lifetime during repeated selections, and the 4.5C synchronization uncertainties. Check partial coverage and cancellation before considering any wider retrieval. Physical corner claims remain deferred.

## 4.8 | Targeted telemetry performance and resources

**Offline PASS on stage2.** Sector and event windows now collect the supported native channel intervals during the existing channel summary pass. Speed keeps its independent scan. On a deterministic 360-car-row, 360-fix lap, run construction dropped from nine scans to five. Analytical, comparison, channels and spatial responses matched their respective pre-change serialized bytes. Interval selection, clipping, exposure denominators and gap handling are preserved.

### Cache and retrieval

- Selected, date-bounded car and location requests bypass the provider's raw observation caches. Temporary decoded bodies and normalization allocations can overlap. The 32-entry normalized car cache supports analytical, legacy, comparison, channel and spatial reads. Profiles use the numbered channels query. The 64-entry window cache uses season revision, round, session, canonical driver and requested lap. Downstream keys use resolved provider session, driver number, lap and exact bounds, and spatial also keys on meeting and schema. Fastest and numbered aliases can each keep a window while sharing one normalized trace. The offline fixture reused one car read across representations, including comparison.
- The 16-entry spatial cache retains native normalized fixes. The API projects one union timeline with car readings and positions, which adds interpolated fields at the other stream's timestamps. A second analytical observation array is absent. Server responses are constructed per request. The frontend retains independently usable representations by selection. Unobserved channel responses, including their event windows, now become collectible after **5 minutes instead of 60**. Active observers and the mounted profile's compact summaries retain their data. Revisiting after eviction can require a new request. Comparison and spatial already use a five-minute inactive lifetime. Analytical queries retain the shared lifetime.
- Success and unavailable freshness remain 300 s and 15 s in the selected backend caches. Expired entries cannot serve hits. Pruning on insertion or cache inspection releases expired entries, including idle entries when activity resumes. Idle stores can retain up to their bounded entry counts without a timer. Oversize and unavailable recovery is covered offline. The shared two-slot semaphore gates selected car and location loads, including selections made by comparison. Each API request has a 22 s provider budget. The 2,000-row guard applies before sorting and the 1 MiB cap applies before JSON decoding, independently for selected car and location responses. These are per-operation limits. Decoding, concurrent projections and serialization add transient memory.
- Driver Profiles opens without trace requests and metric changes are local. One explicit load runs at a time with five slots per driver, including pending or failed slots. The same numbered query shares fresh data with Channels and Sectors, and misses can be removed and retried after the short freshness window. Partial observations remain usable. There is no retrieval queue. Selection-scoped observers forward cancellation. An explicit profile fetch can finish once in the shared cache after navigation, but a removed selection cannot regain a sample from it.

### Payload and interaction

Measured compact JSON and local gzip bytes on the same synthetic fixture before and after. The comparison used the same selected lap on both sides to exercise reuse.

| Response | JSON bytes | Local gzip bytes |
| --- | ---: | ---: |
| Analytical, one native sample array | 115,482 | 11,744 |
| Comparison, aligned columns and lap metadata | 61,465 | 5,898 |
| Channels, events and summaries | 34,135 | 4,207 |
| Sector timing and metrics within channels | 1,490 | 503 |
| Event windows within channels | 13,524 | 1,297 |
| Spatial, 720 synchronized rows with events and sector markers | 249,783 | 25,591 |

Repeated spatial row keys account for substantial raw bytes. A diagnostic positional encoding of the same rows measured 159,207 JSON bytes and 24,324 local gzip bytes. That gzip difference and the existing selected-lap scope did not justify maintaining a second schema and client decoder. Existing API fields and encoding remain available. Local gzip measurements do not establish production compression.

Recursive Python shallow-size sums with shared references counted once measured approximately 3.3 kB per fixture window entry, 265 kB per normalized car entry and 69 kB per spatial entry. The fixture's separately parsed spatial and channels objects measured 849 kB and 172 kB in Python. These are object-size estimates on one fixture and exclude allocator overhead, other cache families and in-flight work. JavaScript heap, process RSS, browser frame rates and hosting headroom are unmeasured.

Replay uses elapsed monotonic time and binary timestamp lookup. Model, geometry, colour paths and chart paths stay stable during marker movement. Camera and playback controls stay local. Animation frames and listeners are released on pause or unmount, and visibility changes pause playback. Unsupported intervals still show gaps. Comparison reuses prepared columns and range slices while moving the cursor. Channels batch event strokes, Sectors filters bounded event lists, and profile aggregates cover at most five rows per driver. The workstation and its Channels, Sectors, Replay and Profiles views remain lazy.

### Interpolation and Stage 5 handoff

Keep independent car and spatial limits at **0.6 s**. Stage 4.5C joint coverage was 95.95% and 95.93%, with median held-out XY residuals of 10.27 and 8.89 native units. The 0.4 s limit lost substantial support, and longer limits bridged common outages while admitting larger residuals in different eligible populations. Withholding one Hamilton observation recreated the 640 ms bracket. The actual adjacent bracket was 400 ms. Stage 5 needs fresh authorization and independent evidence for clock alignment, coordinate compatibility, cadence, held-out error, transitions, pits and interruptions across drivers and sessions.

At the observed ~240 kB per selected lap, 20 drivers × 50 laps would illustrate roughly 240 MB of uncompressed single-lap JSON. Concatenation repeats metadata, native and interpolated fields, timing and events, and ties memory to full-race length. Use a common UTC timeline, compact native multi-driver locations with per-driver gaps, independent timing and event streams, time-windowed or chunked retrieval and detailed telemetry for selected drivers. Budget replay cache and storage separately. Require explicit provider access, retention, display and redistribution permissions and validated native coordinate compatibility. Reuse the playback clock, native coordinate renderer, gap-aware interpolation, timestamp lookup, telemetry HUD, event navigation, identity and provenance. Integrate with existing Race Gaps, Race Control, Tyre Strategy and Pit Stops. Keep Fastlytics as the permanent functional and UX reference below.

### Offline verification and Stage 4.9 readiness

Passed 50 focused backend and 43 focused frontend tests. Full suites passed 203 backend tests including all 21 offline API contracts, and 114 frontend tests, 317 combined. The new regressions cover shared run scans and expiry of inactive channel event windows while profile summaries remain usable. Isolated imports, disabled historical and spatial defaults, Git whitespace, protected paths and all three documented SHA-256 baselines passed. No live or browser measurements.

| JavaScript | Minified kB | Gzip kB |
| --- | ---: | ---: |
| Entry | 709.05 | 202.16 |
| TelemetryWorkstation | 29.96 | 10.23 |
| ChannelAnalysis | 9.97 | 3.75 |
| CircuitReplay | 17.66 | 6.71 |
| SectorAnalysis | 3.68 | 1.71 |
| DriverProfiles | 11.53 | 4.57 |

One Vite production build passed with the existing entry warning. Entry remains smaller than at Stage 3 completion. Historical integration and `OPENF1_SPATIAL_ENABLED` stay off by default. Ready for the separate Stage 4.9 final review.

## 4.9 | Independent final review

**CONDITIONAL PASS.** The offline review found no P0 or P1 defects. All 203 backend and 114 frontend tests passed, including the 21 offline API contracts. The production entry remained 709.05 kB minified and 202.16 kB gzip.

- **P2-01.** A normalized `pit_in=True` observation excluded timing eligibility while allowing lap-relative estimated distance and comparison. The provider alias `is_pit_in_lap=True` correctly suppressed both.
- **P2-02.** The telemetry catalog cache imposed no wait timeout on callers joining an in-flight load. A follower could outlast its own request budget.

## 4.10 | Targeted hardening

**PASS.** Selected-lap analysis now uses the same normalized pit evidence as eligibility, including pit-out evidence from the following lap. A confirmed excursion suppresses lap-relative distance and aligned comparison. Native channels, elapsed-time windows, consistent recorded sector splits and supported replay trajectories remain available. Sector markers on these laps still derive from timing, subject to the same boundary and support checks. Unknown pit status remains unverified.

Catalog followers use their remaining request budget and receive HTTP 504 when it expires. The shared loader continues and can publish its successful result to the cache.

Both focused regressions passed. All 205 backend tests passed, including the 21 offline API contracts. Frontend files were unchanged in 4.10, so the 114 frontend tests and production build carry forward from 4.9. The combined count is 319. Isolated standard-library imports and runtime import without FastF1 passed. Historical integration and spatial retrieval default to disabled. The same 51 checkpoint files are intended relative to Stage 3, with 13 modified and 38 new. The Stage 4.9 selective staging commands still apply.

Stage 4 is ready for its development checkpoint. Release still requires applicable provider access and redistribution rights, historical ingestion authorization, driver-image licensing, broader authorized coverage, browser usability checks and production memory and concurrency validation. Physical corner boundaries, precise racing lines and external SVG registration remain deferred.

Stage 5 can reuse the elapsed-time clock and controls, gap-aware native rendering and timestamp lookup, driver selection, telemetry HUD and event navigation. Use the existing session identity and historical dataset interfaces alongside Positions, Race Gaps, Race Control, Tyre Strategy and Pit Stops. A common UTC timeline needs compact windowed location streams for simultaneous drivers, a synchronized timing tower, independent events, selected-driver telemetry, pit and lap transitions and dedicated cache and storage budgets. The roughly 240 kB selected-lap response illustrates why session-scale acquisition and replay need a separate data contract and authorization.

## Stage 5 | Permanent product direction for historical race replay

[Fastlytics race replay](https://fastlytics.app/race/2026-abu-dhabi-grand-prix/replay?session=R&drivers=ANT,RUS) is the permanent functional and UX reference for Stage 5. Use it as inspiration for how replay works and feels. Build our own implementation with independently sourced, authorized data and assets. Do not copy proprietary code, assets or data from Fastlytics.

Viewers should be able to play, pause, seek and change playback speed while watching multiple drivers move around the circuit. Keep the timing tower synchronized with the map. Let viewers follow selected drivers and inspect telemetry, tyre information, pit stops and race control events at the same point in race time.

Keep Stage 4.5’s native spatial architecture reusable for replay. Preserve per-driver UTC observations, independent channel availability, bounded interpolation and visible gaps so Stage 5 can synchronize drivers and events on a shared session clock. Stage 4.5 remains limited to selected-lap inspection. Multi-driver historical replay stays in Stage 5.
