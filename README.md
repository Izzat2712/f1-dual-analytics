# Dual-Mode Formula 1 Analytics Platform

Formula 1 analytics website with two user experiences in one product:

- `Casual Mode` for fans
- `Nerd Mode` for engineering-focused analysis

Supports season and round navigation from 2021 through the latest published season.

## Website Features

### Global

- Season selector and round selector
- Track ribbon (circuit, country, locality, race date)
- Next-session countdown card
- Team/driver visual assets
- Responsive layout for desktop and mobile

### Casual Mode

- Driver standings table
- Constructor standings table
- Qualifying results
- Round race results
- Full-season round summary table
- Driver points progression chart
- Constructor points progression chart
- Sprint-weekend handling where available

### Nerd Mode

- `Positions` tab
  - Lap-by-lap position traces
  - Race/sprint summary view
  - Driver filtering and legends

- `Tyre Strategy` tab
  - Stint visualization by driver
  - Compound coloring
  - Per-stint detail popup

- `H2H` tab
  - Driver vs driver lap-time comparison
  - Track dominance view and sector breakdown
  - Race/sprint session switching

- `Telemetry` tab
  - Per-card driver and lap selectors
  - OpenF1/synthetic source labels
  - Cards for speed trace, gear shifts, throttle input, brake input, and RPM
  - Per-card loading states and telemetry warnings

- `Race Engineer` tab
  - Driver analysis
  - Lap prediction
  - Strategy what-if simulation
  - Network simulation
  - Engineer radio recommendation

### Data Notes

- Primary race result/lap context: Jolpica/Ergast
- Telemetry source: OpenF1 when available, otherwise synthetic fallback
- Tyre strategy uses OpenF1 compounds when authenticated with `OPENF1_ACCESS_TOKEN`, or with `OPENF1_USERNAME` and `OPENF1_PASSWORD` so the backend can refresh tokens automatically; Jolpica pit-stop data is not used for compounds because it cannot identify real tyre choices.
- Sprint qualifying is derived from sprint grid when direct source data is unavailable

## Automated race weekend updates

The [Auto-update F1 data workflow](.github/workflows/auto-update.yml) uses the Jolpica calendar for the current UTC season and also checks the preceding season in January. It checks for qualifying, sprint and race classifications every 30 minutes from the first scheduled session until 48 hours after the final scheduled session. Outside that window it checks every six hours for recent updates and outstanding classifications. The lightweight calendar lookup still runs every 30 minutes so moved or postponed weekends can enter the faster polling window. Times come from the API. GitHub may delay scheduled runs. [GitHub schedule documentation](https://docs.github.com/en/actions/reference/workflows-and-actions/events-that-trigger-workflows#schedule)

The workflow checks classification rows before calling `update-gp.ps1` and checks archived laps before warming a positions cache. Race timing uses Jolpica with an OpenF1 fallback. Sprint timing uses the free OpenF1 historical API from 2023 onward. Practice results and standalone sprint qualifying are outside the existing dataset. Sprint qualifying order is populated when sprint results arrive. Season data and caches are validated independently, so classifications can publish while archived timing is still pending. Recent timing is retried for 21 days, and the most recent Grand Prix remains eligible until the next one starts. A manual run can target an older round. [OpenF1 historical API](https://openf1.org/)

Validated changes are limited to `backend/data/season_<year>.json` and the selected round's `backend/data/positions_cache/<year>_<round>_{race,sprint}.json`. An incomplete response cannot replace published classifications, qualifying times, standings entries or timing coverage. The workflow compares JSON content and pushes only if it has a staged change. Runs are serialized, and a concurrent push to the default branch causes a safe non-fast-forward failure. Dispatch the workflow again to retry from the current branch tip.

### Enable on GitHub

The calendar and results check runs using Python 3.11's standard library. The runner installs `backend/requirements.txt` once before manual regression tests or before a scheduled run prepares an available update. Scheduled checks with no update skip that install. Dry runs leave checkout credentials unpersisted and skip staging, pushes, and deploy hooks.

1. After review, merge the workflow and its supporting files into the default branch, currently `main`. Track the root `update-gp.ps1` so Actions can run it. The initial merge can trigger the normal Render and Vercel Git deployments.
2. In **Settings → Actions → General**, allow GitHub Actions and the official `actions/checkout` and `actions/setup-python` actions. The publishing job requests `contents: write` on the built-in `GITHUB_TOKEN`. Repository and organization policy must permit that grant. No personal access token is required. Direct bot pushes must be permitted on the default branch. If a branch rule requires PRs, checks or signed commits that block the bot, leave scheduling disabled until your repository's rules allow this publishing path.
3. Configure Render and optionally Vercel as described below. In **Actions → Auto-update F1 data → Run workflow**, select `main`, leave **dry_run** checked, and use `season=2026`, `round=5` to test a historical sprint weekend. A run with up-to-date data will report no changes. Both inputs are optional. A round alone uses the current season, and leaving the round blank selects an active weekend or the latest race.
4. In **Settings → Secrets and variables → Actions → Variables**, create the repository variable `F1_AUTO_UPDATE_ENABLED` with the value `true`. Upcoming schedules now run unattended. To publish immediately, use **Run workflow** on `main` with **dry_run** unchecked. After the first actual data push, confirm that the commit contains only generated JSON and that Render deployed the same SHA. Check the updated round on the website.
5. To pause scheduled publishing, delete the variable or set it to `false`. Manual runs are still available. GitHub may disable scheduled workflows in public repositories after 60 days without activity. Re-enable the workflow from the **Actions** tab if this happens. The job uses the standard Ubuntu runner and free historical APIs. [GitHub token behavior](https://docs.github.com/en/actions/how-tos/write-workflows/choose-when-workflows-run/trigger-a-workflow#triggering-a-workflow-from-a-workflow)

### Render and Vercel

| Service | Configuration |
| --- | --- |
| Render | Connect the backend service to `main`, set **Root Directory** to `backend`, and ensure build filters include `backend/data/**`. Set **Auto-Deploy** to **On Commit**. Bot pushes are Git pushes, but pushes made with `GITHUB_TOKEN` do not start a second Actions workflow. Render's **After CI Checks Pass** requires checks on the new commit, so it can stall for these commits. For hook-based deployment, copy the service's **Settings → Deploy → Deploy Hook** to the GitHub Actions secret `RENDER_DEPLOY_HOOK` and turn Render Auto-Deploy **Off** to avoid duplicate builds. With Auto-Deploy off, use Render's **Manual Deploy** for backend changes you push yourself. |
| Vercel | Keep the frontend connected to `main` with Root Directory `frontend` and the production `VITE_API_BASE` set to the Render backend URL. Race data is fetched from Render at runtime, so a data-only push needs no Vercel rebuild. If your Vercel configuration needs an explicit data-triggered frontend rebuild, create a hook for `main` under **Project Settings → Git → Deploy Hooks** and store it as `VERCEL_DEPLOY_HOOK` in GitHub. Vercel still applies project and commit-author rules, especially for private repositories on Hobby, so check the Vercel deployment status for the first bot SHA if you enable this hook. |

Add optional credentials under **Settings → Secrets and variables → Actions → Secrets**. Leave deployment hook secrets unset to use the Git integrations above. The workflow also accepts `OPENF1_ACCESS_TOKEN` or the pair `OPENF1_USERNAME` and `OPENF1_PASSWORD` if you already have credentials. They are optional for historical timing. Hook requests occur only after a successful push with validated changes. A successful request queues a build. If a hook fails after the push, use the affected host's dashboard to deploy the pushed commit. [Render auto-deploys](https://render.com/docs/deploys#automatic-deploys), [Render deploy hooks](https://render.com/docs/deploy-hooks), [Vercel deploy hooks](https://vercel.com/docs/deploy-hooks), [Vercel commit access rules](https://vercel.com/docs/deployments/troubleshoot-project-collaboration)

### Local testing and manual fallback

From the repository root on Windows, run the offline tests and a live dry run with Python 3.11 and PowerShell 7 (`pwsh`). The temporary result files are discarded after validation.

```powershell
py -3.11 -m unittest discover -s backend/tests -v
py -3.11 -m venv backend/.venv
.\backend\.venv\Scripts\python.exe -m pip install -r backend/requirements.txt
.\backend\.venv\Scripts\python.exe backend/scripts/auto_update.py dry-run --season 2026 --round 5
```

The original manual updater is still available. Review the generated files before committing. Use `-Session Both` for a sprint weekend if both timing caches are needed.

```powershell
.\update-gp.ps1 2026 9
```
