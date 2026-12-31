from airflow.sdk import dag
from airflow.providers.databricks.operators.databricks import DatabricksRunNowOperator
from pendulum import datetime, duration

@dag(
    start_date=datetime(2026, 12, 1, tz="America/New_York"),
    schedule=None,  # manual runs only for now
    default_args={"retries": 3, "retry_delay": duration(minutes= 5)},
    tags=["f1"],
)
def f1_pipeline():
    ingest = DatabricksRunNowOperator(
        task_id= "land_bronze_notebook",
        job_id= 648616752662236,
        job_parameters={"seasons": "2024",
                        "rounds": "2"}  # seasons and rounds, both as strings
    )

    load = DatabricksRunNowOperator(
        task_id= "f1_load_bronze",
        job_id= 568513213807902
    )

    ingest >> load

f1_pipeline()