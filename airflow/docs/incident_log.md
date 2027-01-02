# Incident log

Failures in the F1 pipeline: what broke, what it affected, and how it was fixed. Times are US Eastern.

## 2027-01-01: Misspelled source column in `stg_results` (planned test)

I broke this model on purpose to see how the pipeline handles a failed model. It ran in the `dev` target, so the gold tables were not involved.

| | |
|---|---|
| **DAG** | `f1_pipeline`, manual run |
| **Failed task** | `dbt.stg_results_run` |
| **Triggered** | 8:32 PM |
| **Final failure** | 8:39 PM, after one retry |
| **Recovered** | 8:45 PM, everything turned green |

**What broke**

In `stg_results.sql`, the source column `TeamId` was misspelled as `TeamIdd`.

**How it was noticed**

By watching the run in Airflow. There is no failure alert yet, so a scheduled run that failed this way would have gone unnoticed until someone opened Airflow.

**Impact**

| Result | dbt tasks | Which ones |
|---|---|---|
| Succeeded | 9 | The other three staging models, the `team_history` seed, `dim_race` and `dim_team`, with their tests |
| Failed | 1 | `stg_results` |
| Never ran (`upstream_failed`) | 19 | `dim_driver`, `fct_results`, `fct_laps`, `fct_pit_stops`, their tests, and every test that depends on them or on `stg_results` |

I predicted these numbers from the graph before the run, and they matched.

The blocked tables were not rebuilt, so they still held the data from the previous run. A query on `fct_results` would have worked and looked normal, with nothing to show that the data was out of date.

**Cause**

The task log named the column and suggested the fix:

```
[UNRESOLVED_COLUMN.WITH_SUGGESTION] A column, variable, or function parameter
with name `TeamIdd` cannot be resolved. Did you mean one of the following? [`TeamId`, ...
```

dbt read the project without an error, because it does not check that source columns exist. The mistake only appeared when Databricks ran the SQL.

**Fix**

Corrected the spelling, then cleared `stg_results_run` and its downstream tasks in Airflow. All downstream tasks ran and completed successfully.

**What I learned**

- The retry did not help. Retries fix temporary problems, such as an API limit, not mistakes in the code.
- One model per task makes the cause easy to find and lets me restart from the failed model.
- A pull request would have caught this first. CI runs `dbt build` on Databricks and must pass before merging.

**Follow-up**

- [ ] Add a failure alert to the DAG
