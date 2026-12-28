# garmin-cli

Use `garmin` to read Garmin Connect health data, export activities, build running workouts and sync your history to local Parquet files.

[Health](#health-commands) · [Activities](#activity-commands) · [Workouts](#workout-commands) · [Sync](#sync-commands) · [Agent skill](#agent-skill)

## Installation

Homebrew, Cargo and release archives include both `garmin` and `garmin-cli`. Use `garmin` for new commands. Existing scripts can keep using `garmin-cli`.

### Homebrew (macOS/Linux)

```bash
brew install vicentereig/tap/garmin
```

Upgrade an existing installation with `brew upgrade vicentereig/tap/garmin`.

### Cargo

```bash
cargo install garmin-cli
```

### Binary Download

Pre-built binaries for macOS and Linux (amd64/arm64) are available on the [releases page](https://github.com/vicentereig/garmin-cli/releases).

## Sign in

Run `garmin auth login` in your terminal and follow the prompts. Check the session with `garmin auth status` or end it with `garmin auth logout`.

Garmin International and Garmin China use separate accounts. The default is `garmin.com`. For mainland China, run `garmin --domain cn auth login`. The CLI remembers the region for each profile.

You can override the region with `--domain` or `GARMIN_DOMAIN`. International accepts `com`, `global`, `international` and `garmin.com`. Mainland China accepts `cn`, `china` and `garmin.cn`.

For multiple accounts, use the same profile when signing in and reading data. You can also set `GARMIN_PROFILE`.

```bash
garmin --profile work auth login
garmin --profile work health summary
```

## Health Commands

```bash
# Daily summary
garmin health summary
garmin health summary --date 2025-12-13

# Sleep
garmin health sleep
garmin health sleep --date 2025-12-13
garmin health sleep --days 7

# Stress
garmin health stress
garmin health stress --date 2025-12-13
garmin health stress --days 7

# Heart rate
garmin health heart-rate
garmin health heart-rate --date 2025-12-13

# Body battery
garmin health body-battery
garmin health body-battery --date 2025-12-13

# Steps (with date range)
garmin health steps
garmin health steps --days 28

# Calories
garmin health calories
garmin health calories --days 7

# Weight
garmin health weight
garmin health weight --from 2025-01-01 --to 2025-12-31
garmin health weight-add 80.2 --unit kg

# VO2 Max
garmin health vo2max
garmin health vo2max --date 2025-12-10

# Training readiness (score, level, acute load, HRV)
garmin health training-readiness
garmin health training-readiness --date 2025-12-13
garmin health training-readiness --days 14

# Training status (load, ratio, focus)
garmin health training-status
garmin health training-status --date 2025-12-13
garmin health training-status --days 14

# HRV
garmin health hrv
garmin health hrv --date 2025-12-13

# Fitness age
garmin health fitness-age

# Performance metrics
garmin health lactate-threshold --days 90
garmin health race-predictions --date 2025-12-13
garmin health endurance-score --days 30
garmin health hill-score --days 30
garmin health personal-records
garmin health performance-summary

# Additional health metrics
garmin health spo2
garmin health respiration
garmin health intensity-minutes
garmin health blood-pressure --from 2025-01-01 --to 2025-12-31
garmin health hydration

# Health insights (sleep/stress correlations)
garmin health insights
garmin health insights --days 28
```

## Activity Commands

```bash
# List activities
garmin activities list
garmin activities list --limit 20

# Get activity details
garmin activities get 21247810009

# Read or edit activity notes
garmin activities note get 21247810009
garmin activities note set 21247810009 "Felt controlled. Left calf slightly tight."
garmin activities note clear 21247810009

# Download activity (Garmin FIT archive, GPX, TCX)
garmin activities download 21247810009 --type fit --output activity.fit.zip
garmin activities download 21247810009 --type gpx --output activity.gpx

# Upload activity
garmin activities upload activity.fit
```

## Workout Commands

Wireless delivery and calendar management require Garmin CLI 2.4.0 or later. Check your version with `garmin --version`.

- [Send workouts, check pending transfers and manage calendar dates](docs/workout-delivery.md). Preview a send with `--dry-run`. A queued workout still needs a normal Garmin sync.
- [Inspect a watch, compare selected FIT files and verify private backups](docs/watch-workouts.md). Garmin CLI 2.5 adds experimental read-only USB access, local keep lists and single-workout previews. To free space, remove the local copy on your watch after checking the saved version.

**Keep the Connect original.** `garmin workouts delete` removes your saved template from Connect and leaves the watch copy in place.

Preview a running workout offline before saving it. The preview prints the JSON that Garmin Connect will receive.

```bash
garmin workouts create --name Intervals --dry-run \
  --steps "wu 10m @z2; 3x(int 4m @z4, rec 3m @z3); cd 10m @z1"
```

Remove `--dry-run` to save the workout. Add `--schedule YYYY-MM-DD` to put it on your calendar. If scheduling fails after creation, use the returned ID with `garmin workouts schedule ID YYYY-MM-DD` to avoid a duplicate.

### Running steps

Separate steps with semicolons or commas. Each step needs a kind and an end condition. A target and a note are optional.

| Part | Accepted notation |
| --- | --- |
| Kind | `wu` (warmup), `int` (interval), `rec` (recovery), `cd` (cooldown), `rest`, `other` |
| End | Lap button (`lap`), time (`90s`, `10m`, `1h30m`, `4:00`, `1:05:00`) or distance (`400mt`, `0.4km`, `1.5mi`) |
| Target | Heart rate zones `@z1` through `@z5`, a pace such as `@4:30/km` or a range such as `@7:00-7:20/mi` |
| Note | Text in square brackets, such as `[Relax shoulders]` |
| Repeat | `3x(int 400mt, rec 90s)` repeats the group three times. Use 1–99 repetitions without nesting. |

Use `m` for minutes and `mt` for meters. A timed step can last from one second to six hours. A distance step can cover up to 100 km. A single pace target allows five seconds either side of the stated pace.

### Saved workouts

Use `garmin workouts list` to find an ID. Replace `ID` below with the workout you want.

| Command | Result |
| --- | --- |
| `garmin workouts get ID` | Print workout details as JSON |
| `garmin workouts types` | Show Garmin’s step, target, condition and sport types |
| `garmin workouts download ID --output tempo.fit` | Save a FIT file |
| `garmin workouts create --file workout.json` | Create a workout from a [WorkoutCreate payload](docs/garmin-workout-api.openapi.yaml) |
| `garmin workouts delete ID` | Ask before deleting the Connect template |

The CLI cannot edit or clone a saved workout. `workouts unschedule` targets one editable calendar occurrence.

## Device Commands

```bash
# List devices
garmin devices list

# Get device details
garmin devices get 3442975663

# Show device history from synced data
garmin devices history
```

## Profile Commands

```bash
# Show profile
garmin profile show

# Show settings
garmin profile settings
```

## Sync Commands

Sync writes Garmin data to local Parquet files. To resume an interrupted run, use the same profile, storage directory and mode. Check `garmin sync status` before restarting. If work remains blocked, the command exits with an error. A claim can remain active for 30 minutes. Rerun the same command after the recovery time shown. Clearing the queue discards saved work.

```bash
# Sync recent data (latest mode)
garmin sync run

# Sync specific date range
garmin sync run --from 2025-01-01 --to 2025-12-31

# Backfill historical data
garmin sync run --backfill

# Sync only activities
garmin sync run --activities

# Sync only health data
garmin sync run --health

# Sync only performance metrics
garmin sync run --performance

# Plan the local queue without fetching the queued records
garmin sync run --dry-run

# Check sync status
garmin sync status

# Reset failed sync tasks
garmin sync reset

# Clear pending sync tasks
garmin sync clear
```

### Local storage

The default directory is `~/.local/share/garmin` on Linux and `~/Library/Application Support/garmin` on macOS. Set `--storage PATH` on sync commands to use a different directory.

| File | Contents | Partition |
| --- | --- | --- |
| `sync.db` | SQLite queue and sync state | Single file |
| `activities/*.parquet` | Activity summaries | Week |
| `track_points/*.parquet` | GPS points and available heart rate, cadence, power and speed readings | Day |
| `daily_health/*.parquet` | Sleep, stress, HRV and other daily metrics | Month |
| `performance_metrics/*.parquet` | Training status, readiness, VO₂ max and race predictions | Month |

Four workers fetch data and four write it. A buffer holds up to 100 items. Each process serializes writes to the same partition. Avoid running two syncs against the same directory.

### Querying with DuckDB

Use DuckDB to query the files without connecting to Garmin.

```bash
# Install DuckDB CLI
brew install duckdb  # macOS
# or download from https://duckdb.org

# Set your data path
# Linux users can set GARMIN_DATA="$HOME/.local/share/garmin" instead
export GARMIN_DATA="$HOME/Library/Application Support/garmin"

# Query activities from all partitions
duckdb -c "SELECT * FROM '$GARMIN_DATA/activities/*.parquet' ORDER BY start_time_local DESC LIMIT 10"

# Query health data for a specific month
duckdb -c "SELECT * FROM '$GARMIN_DATA/daily_health/2025-01.parquet' ORDER BY date"

# Aggregate across all health data
duckdb -c "SELECT date, steps, resting_hr, sleep_seconds/3600.0 as sleep_hours FROM '$GARMIN_DATA/daily_health/*.parquet' WHERE date >= '2025-01-01' ORDER BY date"
```

To compare training status, readiness and VO₂ max over time, run this query in DuckDB.

```sql
-- macOS path shown; use ~/.local/share/garmin on Linux
SELECT date, training_status, training_readiness, vo2max
FROM '~/Library/Application Support/garmin/performance_metrics/*.parquet'
WHERE date >= '2025-12-01'
ORDER BY date DESC;
```

## Agent skill

Copy [skills/garmin-cli](skills/garmin-cli) into your agent’s skills directory, or point the agent at [SKILL.md](skills/garmin-cli/SKILL.md). The skill uses the installed `garmin` command and works without a vendor-specific plugin. Sign in through your own terminal. Keep credentials and MFA codes out of chat.

## Example Output

### Performance Summary

```
$ garmin health performance-summary

Performance Summary for 2025-12-19
==================================================
VO2 Max:             53.1 ml/kg/min
Fitness Age:         37 years (actual: 43)
Training Status:     strained 1
Training Load:       306 acute / 249 chronic (ratio: 1.20 OPTIMAL)
Load Focus:          anaerobic shortage
Training Readiness:  32 (LOW)

Lactate Threshold
------------------------------
  Heart Rate:        162 bpm
  Pace:              4:24/km
  Last Updated:      2025-11-01

Race Predictions
------------------------------
  5K                     21:13  (4:14/km)
  10K                    45:21  (4:32/km)
  Half Marathon        1:42:47  (4:52/km)
  Marathon             3:46:27  (5:22/km)
```

### Training Status History

```
$ garmin health training-status --days 7

Date           Status    Acute  Chronic        Ratio
------------------------------------------------------
2025-12-19 strained      306      249         1.20
2025-12-18 strained      212      232         0.90
2025-12-17 strained      146      223         0.60
2025-12-16 strained      171      231         0.70
2025-12-15 strained      221      235         0.90
2025-12-14 unproductive  268      240         1.10
2025-12-13 unproductive  314      244         1.20
```

### Health Insights

```
$ garmin health insights --days 28

╔══════════════════════════════════════════════════════════════════╗
║                     HEALTH INSIGHTS (28 days)                    ║
╚══════════════════════════════════════════════════════════════════╝

RESTORATIVE SLEEP RATIO
   Your avg: 38%  |  Target: >45%  |  Last night: 22%

STRESS CORRELATION
   Low restorative (<30%) -> avg next-day stress: 38
   High restorative (>45%) -> avg next-day stress: 24

TODAY'S PREDICTION
   Based on last night (50m restorative, 22%):
   Expected stress: HIGH (35-45 avg expected)
```

## Community contributions

- [Andoni A. (@andoniaf)](https://github.com/andoniaf/garmin-cli/tree/5a88b88) built the workout commands, running notation and scheduling support. The [original skill](https://github.com/andoniaf/garmin-cli/tree/836cc97/plugins/garmin-cli) informed the portable agent instructions.
- [Han Xu (@hxu)](https://github.com/hxu/garmin-cli/commit/5e19bdcf2231c4c0fa4b243d129b24060fbe940c) corrected activity and GPX task counts and reported [the backfill restart issue](https://github.com/vicentereig/garmin-cli/issues/18).
- [@grunt3714-lgtm](https://github.com/grunt3714-lgtm/garmin-cli/commit/ae95ce81abb09674bcda9813888699a3510235dc) fixed historical race predictions and training status. The [OpenClaw skill](https://github.com/grunt3714-lgtm/garmin-cli/tree/5611c10/integrations/openclaw) also informed the health instructions.
- [@leovct](https://github.com/vicentereig/garmin-cli/pull/29) updated Arrow and Parquet to version 58.

## License

MIT
