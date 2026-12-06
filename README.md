# F1 Pit Strategy Analytics

**Business question:** How many positions do pit-stop strategy and timing gain or lose, by team and season?

This is an analytics engineering project. Raw F1 timing data lands in Databricks as bronze Delta tables, dbt models it into a Kimball star schema, and Airflow orchestrates the pipeline. Every change is merged by pull request.

It is a re-platform of an earlier Microsoft Fabric build (kept in [`legacy/fabric/`](legacy/fabric/)). The [migration notes](#migration-from-fabric) below explain what changed and why.

## Architecture

```mermaid
flowchart LR
    A[fastf1<br/>laps, results, schedule] --> C[ingestion/land_bronze.ipynb]
    B[Jolpica API<br/>pit stops] --> C
    C -->|Parquet| D[(UC volume<br/>f1.bronze.landing)]
    D -->|COPY INTO| E[(f1.bronze<br/>raw Delta tables)]
    E -->|dbt| F[(f1.silver<br/>typed, cleaned)]
    F -->|dbt| G[(f1.gold<br/>star schema)]
    G --> H[Dashboard]
```

| Layer | Contents | Built by |
| --- | --- | --- |
| Bronze | Source data as landed, plus `season`, `round`, `_source`, `_ingested_at` | `ingestion/land_bronze.ipynb` + `databricks/01_bronze_tables.sql` |
| Silver | Typed, renamed, deduplicated staging models | dbt (Week 2) |
| Gold | Facts and dimensions below | dbt (Week 2) |

## Gold layer star schema

```mermaid
---
title: F1 Race Analytics, Gold Layer Star Schema
---
erDiagram
    DIM_RACE   ||--o{ FCT_LAP         : "race of"
    DIM_DRIVER ||--o{ FCT_LAP         : "driven by"
    DIM_TEAM   ||--o{ FCT_LAP         : "raced for"

    DIM_RACE   ||--o{ FCT_PIT_STOP    : "race of"
    DIM_DRIVER ||--o{ FCT_PIT_STOP    : "made by"
    DIM_TEAM   ||--o{ FCT_PIT_STOP    : "serviced by"

    DIM_RACE   ||--o{ FCT_RACE_RESULT : "race of"
    DIM_DRIVER ||--o{ FCT_RACE_RESULT : "achieved by"
    DIM_TEAM   ||--o{ FCT_RACE_RESULT : "scored for"

    FCT_LAP {
        string  lap_key         PK "driver x lap x race"
        string  race_key        FK
        string  driver_key      FK
        string  team_key        FK "team version valid on race_date"
        int     lap_number
        int     lap_time_ms
        int     position        "position at end of lap"
        int     stint
        string  tyre_compound
        boolean is_pit_in_lap
        boolean is_pit_out_lap
    }

    FCT_PIT_STOP {
        string  pit_stop_key    PK "pit stop x driver x race"
        string  race_key        FK
        string  driver_key      FK
        string  team_key        FK
        int     stop_number
        int     lap_number
        int     pit_duration_ms
        int     position_before "position on lap before stop"
        int     position_after  "position on lap after stop"
    }

    FCT_RACE_RESULT {
        string  race_result_key PK "driver x race"
        string  race_key        FK
        string  driver_key      FK
        string  team_key        FK
        int     grid_position
        int     finish_position
        int     positions_gained "grid_position - finish_position"
        float   points
        string  status          "Finished, +1 Lap, DNF reason"
        int     total_pit_stops
    }

    DIM_DRIVER {
        string  driver_key       PK
        string  driver_code      "e.g. VER"
        string  full_name
        string  nationality
        int     permanent_number
    }

    DIM_TEAM {
        string  team_key         PK "one row per team version (SCD2)"
        string  team_id          "durable ID across rebrands"
        string  team_name
        string  engine_supplier
        date    valid_from
        date    valid_to         "null or 9999-12-31 when current"
        boolean is_current
    }

    DIM_RACE {
        string  race_key         PK
        int     season
        int     round
        string  race_name
        date    race_date
        string  circuit_name
        string  country
        int     total_laps
    }
```

**Design decisions**
- **Grain is stated on every fact** (see the PK comments). `fct_race_result` holds the headline metric, `positions_gained`, where positive means the driver gained places.
- **`team_key` lives on the facts, not on `dim_driver`.** Drivers change teams, so each fact row records the team the driver raced for at that event.
- **`dim_team` is SCD Type 2 with a durable `team_id`.** Rebrands (for example AlphaTauri → RB) change the source team name. A hand-maintained mapping decides which names are the same team, and facts join to the version valid on `race_date`.
- **No `dim_date`.** Races are the only events, and `dim_race` already carries season, round and date.
- **Conformed dimensions.** All three facts share the same dimensions. Facts are never joined to each other directly.
- **`pit_duration_ms` is pit-lane time** from Jolpica (entry to exit), not stationary time.

## Bronze tables

| Table | Source | Grain | Feeds |
| --- | --- | --- | --- |
| `f1.bronze.events` | fastf1 event schedule | event | `dim_race` |
| `f1.bronze.laps` | fastf1 race session laps | driver × lap × race | `fct_lap`, pit in/out laps |
| `f1.bronze.results` | fastf1 race session results | driver × race | `fct_race_result`, `dim_driver`, `dim_team` |
| `f1.bronze.pit_stops` | Jolpica (Ergast successor) | stop × driver × race | `fct_pit_stop` |

Timedelta columns are stored as integer milliseconds with an `_ms` suffix, because Spark can't read Arrow duration types from Parquet. Apart from that, bronze is untransformed.

## Run it

Databricks Free Edition limits outbound internet, so data is pulled on a local machine and uploaded to a Unity Catalog volume.

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

# 1. In the Databricks SQL editor, run the CREATE CATALOG / SCHEMA / VOLUME
#    statements at the top of databricks/01_bronze_tables.sql.

# 2. Authenticate the Databricks SDK (personal access token).
export DATABRICKS_HOST=https://<your-workspace>.cloud.databricks.com
export DATABRICKS_TOKEN=<token>

# 3. Land a season and upload it: open the notebook, set SEASON, ROUNDS and
#    UPLOAD = True in the parameters cell, then Run All.
jupyter lab ingestion/land_bronze.ipynb

# 4. Run the rest of databricks/01_bronze_tables.sql (COPY INTO + row counts).
```

## Repository layout

```
ingestion/        Notebook that lands raw data (bronze)
databricks/       SQL run in Databricks (catalog, volume, bronze tables)
dbt/              dbt project: silver and gold models (Week 2)
legacy/fabric/    Original Fabric Lakehouse + Power BI semantic model (v1)
```

## Migration from Fabric

v1 was a Fabric Lakehouse with a Direct Lake Power BI semantic model (`legacy/fabric/`). It was built to test Fabric's capabilities. v2 rebuilds it on an analytics engineering workflow. These v1 issues shaped the v2 design:

| v1 (Fabric) | Problem | v2 fix |
| --- | --- | --- |
| Facts join `dim_races` on `Round` only | Round 1 of every season collides, so multi-season analysis breaks | `race_key` built from season + round |
| `dim_teams` keyed on team name text | A rebrand splits one team's history into two teams | SCD2 `dim_team` with a durable `team_id` |
| `dim_drivers` carries `Team` | Mid-career team changes overwrite history | `team_key` on each fact row |
| Race and qualifying results join on text `Abbreviation` / `TeamName` | Text joins break silently on spelling changes | Surrogate keys plus dbt relationship tests |
| Transformations in notebooks, no tests | No guarantee keys are unique or joins are complete | dbt models with tests on keys, relationships and accepted values |

v1 also modeled telemetry, weather, qualifying and standings. v2 is scoped to the pit-strategy question first. Those tables can come back as graceful extensions.

## Status

- [x] Week 1: repo restructured, star schema designed
- [ ] Week 1: bronze tables in Unity Catalog
- [ ] Week 2: dbt silver and gold models, 20+ tests, dbt docs
- [ ] Week 3: Airflow DAG and GitHub Actions CI
