from airflow.sdk import dag
from airflow.providers.databricks.operators.databricks import DatabricksRunNowOperator
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.slack.notifications.slack_webhook import SlackWebhookNotifier
from pendulum import datetime, duration
from cosmos import DbtTaskGroup, ProjectConfig, ProfileConfig, ExecutionConfig, RenderConfig

@dag(
    start_date=datetime(2026, 12, 1, tz="America/New_York"),
    schedule=None,  # manual runs only for now
    default_args={"retries": 3, "retry_delay": duration(minutes= 5)},
    tags=["f1"],
    on_failure_callback= SlackWebhookNotifier(text="Alert: {{ dag.dag_id }} failed on the following run {{ run_id }} ")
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

    freshness = BashOperator(
        task_id= "f1_freshness_check",
        cwd= "/usr/local/airflow/f1_dbt",
        bash_command= "../dbt_venv/bin/dbt source freshness --profiles-dir ../include/dbt",
        retries= 1
    )

    dbt = DbtTaskGroup(
        group_id="dbt",
        project_config=ProjectConfig(
            "/usr/local/airflow/f1_dbt",  # your dbt project folder
            install_dbt_deps=False,  # dbt_packages is already there
        ),
        profile_config=ProfileConfig(
            profile_name="f1_dbt",  # first line of profiles.yml
            target_name="prod",
            profiles_yml_filepath="/usr/local/airflow/include/dbt/profiles.yml",
        ),
        execution_config=ExecutionConfig(
            dbt_executable_path="/usr/local/airflow/dbt_venv/bin/dbt",  # the program you found with ls
        ),
        render_config=RenderConfig(should_detach_multiple_parents_tests=True),
        default_args={"retries": 1},
    )

    ingest >> load >> freshness >> dbt

f1_pipeline()