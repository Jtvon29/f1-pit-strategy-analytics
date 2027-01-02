# F1 Pit Strategy Analytics

**Business question:** How many positions do pit-stop strategy and timing gain or lose, by team and season?

This is an analytics engineering project. Raw F1 timing data lands in Databricks as bronze Delta tables, and dbt models it into a Kimball star schema. An Airflow DAG runs the steps in order, from ingestion to the dbt tests. Changes to `main` go through pull requests, and CI must pass before merging.

It is a re-platform of an earlier Microsoft Fabric build (kept in [`legacy/fabric/`](legacy/fabric/)). The [migration notes](#migration-from-fabric) below explain what changed and why.

## Architecture

```mermaid
flowchart LR
    A[fastf1<br/>laps, results, schedule] --> C[ingestion/land_bronze.ipynb]
    B[Jolpica API<br/>pit stops] --> C
    C -->|Parquet| D[(UC volume<br/>f1.bronze.landing)]
    D -->|COPY INTO| E[(f1.bronze<br/>raw Delta tables)]
    E -->|dbt| F[(staging<br/>stg_* views)]
    F -->|dbt| G[(marts<br/>dim_* and fct_*)]
    G --> H[Dashboard]
```

| Layer | Contents | Built by |
| --- | --- | --- |
| Bronze | Source data as landed, plus `season`, `round`, `_source`, `_ingested_at` | `ingestion/land_bronze.ipynb` + `databricks/01_bronze_tables.sql` |
| Staging | One model per bronze table, columns renamed to snake_case | dbt, `models/staging` |
| Marts | Facts and dimensions below | dbt, `models/marts` |

Staging models are built as views and marts as tables. The dbt target decides where they go:

| Target | Staging and `team_history` seed | Marts |
| --- | --- | --- |
| `prod` | `f1.silver` | `f1.gold` |
| `dev` (default) | the profile's schema, e.g. `f1.dev_jt` | same schema as staging |
| `ci` (GitHub Actions) | `f1.ci` | `f1.ci` |

The layer schemas are set in `f1_dbt/dbt_project.yml`, and the `generate_schema_name` macro applies them only when the target is named `prod`. The catalog comes from the dbt profile.

## Marts star schema

```mermaid
---
title: F1 Race Analytics, Marts Star Schema
---
erDiagram
    DIM_RACE   ||--o{ FCT_LAPS       : "race of"
    DIM_DRIVER ||--o{ FCT_LAPS       : "driven by"
    DIM_TEAM   ||--o{ FCT_LAPS       : "raced for"

    DIM_RACE   ||--o{ FCT_PIT_STOPS  : "race of"
    DIM_DRIVER ||--o{ FCT_PIT_STOPS  : "made by"
    DIM_TEAM   ||--o{ FCT_PIT_STOPS  : "serviced by"

    DIM_RACE   ||--o{ FCT_RESULTS    : "race of"
    DIM_DRIVER ||--o{ FCT_RESULTS    : "achieved by"
    DIM_TEAM   ||--o{ FCT_RESULTS    : "scored for"

    FCT_LAPS {
        string  lap_key         PK "season x round x driver x lap"
        string  race_key        FK
        string  driver_id       FK
        string  team_key        FK "team version valid on race date"
        int     season
        int     round
        int     lap_number
        int     lap_time_ms
        int     position        "position at end of lap"
        int     stint
        string  compound
        int     tyre_life
        boolean fresh_tyre
        string  track_status
        boolean is_accurate
        boolean deleted
    }

    FCT_PIT_STOPS {
        string  pit_stop_key    PK "season x round x driver x stop"
        string  race_key        FK
        string  driver_id       FK
        string  team_key        FK
        int     season
        int     round
        int     stop_number
        int     lap_number
        string  pit_time_of_day
        int     duration_ms     "pit-lane time"
    }

    FCT_RESULTS {
        string  result_key      PK "season x round x driver"
        string  race_key        FK
        string  driver_id       FK
        string  team_key        FK
        int     season
        int     round
        int     grid_position
        int     position
        string  classified_position
        string  status          "Finished, Lapped, Retired, Disqualified, Did not start"
        float   points
        int     laps_completed
        int     q1_ms
        int     q2_ms
        int     q3_ms
        int     time_ms
    }

    DIM_DRIVER {
        string  driver_id        PK "one row per driver"
        string  abbreviation     "e.g. VER"
        int     driver_number    "latest"
        string  full_name
        string  country_code
        int     first_season
        int     last_season
    }

    DIM_TEAM {
        string  team_key         PK "one row per team version (SCD2)"
        string  team_id          "durable ID across rebrands"
        string  constructor_id
        string  team_name
        date    valid_from
        date    valid_to         "exclusive, null when current"
        boolean is_current
    }

    DIM_RACE {
        string  race_key         PK "one row per season x round"
        int     season
        int     round
        string  event_name
        string  official_event_name
        string  event_format
        string  country
        string  location
        date    event_date
    }
```

Only the main columns are shown. `dim_race` also carries the five session names with their local and UTC dates, `dim_driver` carries name and headshot fields, and `fct_laps` carries sector times and speed traps.

**Design decisions**
- **Grain is stated on every fact** (see the PK comments) and enforced by a dbt test.
- **`team_key` lives on the facts, not on `dim_driver`.** Drivers change teams, so each fact row records the team the driver raced for at that event. The facts join `dim_team` on the race date falling within `valid_from` and `valid_to` (exclusive).
- **`dim_team` is SCD Type 2 with a durable `team_id`.** Rebrands (for example AlphaTauri → RB) change the source team name. The hand-maintained seed [`seeds/team_history.csv`](f1_dbt/seeds/team_history.csv) decides which names are the same team.
- **`driver_id` is the driver key.** It is stable across seasons, so `dim_driver` has no surrogate key. `dim_driver` has one row per driver, with attributes from their most recent appearance. Team attributes are kept off it.
- **`stg_laps` has no driver id**, only the three-letter abbreviation. `fct_laps` resolves `driver_id` and team through `stg_results` on season, round and abbreviation.
- **No `dim_date`.** Races are the only events, and `dim_race` already carries season, round and date.
- **Conformed dimensions.** All three facts share the same dimensions. Facts are never joined to each other directly, which is why `fct_pit_stops` carries no tyre data from `fct_laps`.
- **`duration_ms` is pit-lane time** from Jolpica (entry to exit), not stationary time.
- **Not built yet:** the headline metric, positions gained or lost by pit strategy, is still to be derived.

## Bronze tables

| Table | Source | Grain | Feeds |
| --- | --- | --- | --- |
| `f1.bronze.events` | fastf1 event schedule | event | `dim_race` |
| `f1.bronze.laps` | fastf1 race session laps | driver × lap × race | `fct_laps` |
| `f1.bronze.results` | fastf1 race session results | driver × race | `fct_results`, `dim_driver`, team ids for every fact |
| `f1.bronze.pit_stops` | Jolpica (Ergast successor) | stop × driver × race | `fct_pit_stops` |

Timedelta columns are stored as integer milliseconds with an `_ms` suffix, because Spark can't read Arrow duration types from Parquet. Apart from that, bronze is untransformed.

## Run it

Ingestion runs in Databricks, because the notebook reads its parameters from widgets and its credentials from Databricks secrets. dbt runs on your machine and connects to the workspace.

**Load bronze (in Databricks)**

1. Clone this repo into the workspace as a Git folder.
2. In the SQL editor, run the `CREATE CATALOG` / `SCHEMA` / `VOLUME` statements at the top of `databricks/01_bronze_tables.sql`.
3. Create a secret scope named `my-scope` with the keys `F1_USERNAME` and `F1_PASSWORD` (your F1 account, used by fastf1).
4. Open `ingestion/land_bronze.ipynb`, set the `seasons` and `rounds` widgets, leave `upload` on `true`, and run all cells. To test, start with one round. In a Databricks job, pass the same names as task parameters.
5. Run the rest of `databricks/01_bronze_tables.sql` (`COPY INTO` and row counts).

**Build the dbt project (on your machine)**

```bash
python -m venv .venv && source .venv/bin/activate

# Needs a profile named f1_dbt in ~/.dbt/profiles.yml that points at the
# workspace, with a dev target (default, schema dev_<initials>) and a prod target.
pip install dbt-databricks
cd f1_dbt
dbt deps     # installs dbt_utils
dbt seed     # loads team_history
dbt build    # runs models and tests in your dev schema
dbt build --target prod    # builds silver and gold
```

**Run the whole pipeline in Airflow (on your machine)**

The `f1_pipeline` DAG runs `ingest >> load >> freshness >> dbt`. Cosmos turns each dbt model into its own task, so a failed model only stops the models that depend on it. It builds the `prod` target and sends a Slack message if a run fails. For now, runs are started by hand.

1. Install Docker and the [Astro CLI](https://www.astronomer.io/docs/astro/cli/install-cli).
2. Create two Databricks jobs: one that runs `ingestion/land_bronze.ipynb` (job parameters `seasons`, `rounds` and `upload`), and one that runs `databricks/01_bronze_tables.sql`. Put their job IDs in `airflow/dags/f1_pipeline.py`.
3. Create `airflow/.env` with `AIRFLOW_CONN_DATABRICKS_DEFAULT`, `AIRFLOW_CONN_SLACK_DEFAULT` (an incoming webhook), `DBT_DATABRICKS_HOST`, `DBT_DATABRICKS_HTTP_PATH` and `DBT_DATABRICKS_TOKEN`. Git ignores this file.
4. Run `dbt deps` in `f1_dbt/`, then `astro dev start` in `airflow/`, and trigger `f1_pipeline`.

Failures and how they were fixed are recorded in the [incident log](airflow/docs/incident_log.md).

## Tests

`dbt build` runs every test below.

- **Generic tests** in `models/**/_*.yml`: `unique` and `not_null` on keys, `relationships` from each fact to the dimensions, and `dbt_utils.unique_combination_of_columns` to enforce each grain.
- **Singular tests** in `f1_dbt/tests/`:
  - `assert_one_current_version_per_team`: each `team_id` has at most one current row in `dim_team`.
  - `assert_laps_not_more_than_result`: a driver's lap rows must not exceed the result's `laps_completed`. A driver gets one extra lap when their last lap has no lap time, because it was started but never completed. Disqualified drivers are excluded: Hulkenberg was disqualified after the 2024 round 21 race, so he has 30 lap rows but 0 laps in the result.
- **Analyses** in `f1_dbt/analyses/`: `laps_vs_result_diagnostic.sql` lists the drivers who exceed the lap tolerance. It is not a test. Run it with `dbt show --select laps_vs_result_diagnostic` when the test above fails.

## Repository layout

```
ingestion/        Notebook that lands raw data (bronze)
databricks/       SQL run in Databricks (catalog, volume, bronze tables)
f1_dbt/           dbt project
  models/staging  stg_* models, one per bronze table
  models/marts    dim_* and fct_* models plus tests
  seeds/          team_history.csv (team rebrand history)
  tests/          singular tests
  analyses/       diagnostic queries, not built by dbt
airflow/          Astro project: the f1_pipeline DAG, its dbt profile and the incident log
legacy/fabric/    Original Fabric Lakehouse + Power BI semantic model (v1)
```

## Migration from Fabric

v1 was a Fabric Lakehouse with a Direct Lake Power BI semantic model (`legacy/fabric/`). It was built to test Fabric's capabilities. v2 rebuilds it on an analytics engineering workflow. These v1 issues shaped the v2 design:

| v1 (Fabric) | Problem | v2 fix |
| --- | --- | --- |
| Facts join `dim_races` on `Round` only | Round 1 of every season collides, so multi-season analysis breaks | `race_key` built from season + round |
| `dim_teams` keyed on team name text | A rebrand splits one team's history into two teams | SCD2 `dim_team` with a durable `team_id` |
| `dim_drivers` carries `Team` | Mid-career team changes overwrite history | `team_key` on each fact row |
| Race and qualifying results join on text `Abbreviation` / `TeamName` | Text joins break silently on spelling changes | `race_key` and `team_key` surrogate keys, a stable `driver_id`, and dbt relationship tests |
| Transformations in notebooks, no tests | No guarantee keys are unique or joins are complete | dbt models with tests on keys, relationships and grain |

v1 also modeled telemetry, weather, qualifying and standings. v2 is scoped to the pit-strategy question first. Those tables can come back as graceful extensions.

## Status

- [x] Week 1: repo restructured, star schema designed
- [x] Week 1: bronze tables in Unity Catalog (2023-2025 season loaded)
- [x] Week 2: dbt staging models, three dimensions and three facts, 50+ tests
- [x] Week 2: dbt docs
- [x] Week 3: GitHub Actions runs `dbt parse` on every pull request to `main`
- [x] Week 3: `dbt build` in CI, into a separate `f1.ci` schema
- [x] Week 4: Airflow DAG from ingestion to dbt (`prod`), with a Slack failure alert
- [ ] Airflow: run on a schedule and pick the season and round automatically

**Known limitations**
- Only the 2023–2025 seasons are loaded. Older seasons are untested, and older team ids may not match `team_history.csv`.
- `team_history.csv` starts at 2019-01-01, so earlier races would have no team.
- The bronze freshness check fails after 30 days without new data, so it will fail during F1's winter break.
- `COPY INTO` skips files it has already loaded, so results corrected after a race are not picked up unless the file is reloaded with `force = true`.
