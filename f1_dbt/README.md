# f1_dbt

dbt project for the F1 pit strategy analytics pipeline. It turns the bronze tables in Databricks into staging models and a star schema of dimensions and facts.

The project documentation lives in the [root README](../README.md):

- [Architecture](../README.md#architecture) and the [marts star schema](../README.md#marts-star-schema)
- [How to run it](../README.md#run-it), including the Databricks profile and dbt setup
- [Tests](../README.md#tests), including the singular tests and the diagnostic analysis
- [Status and known limitations](../README.md#status)

Quick start, from this folder:

```bash
dbt deps     # install dbt_utils
dbt seed     # load team_history
dbt build    # run models and tests
```
