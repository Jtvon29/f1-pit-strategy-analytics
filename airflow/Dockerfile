FROM astrocrpublic.azurecr.io/runtime:3.4-2

RUN python -m venv dbt_venv && \
    dbt_venv/bin/pip install --no-cache-dir dbt-core==1.12.7 dbt-databricks==1.13.1
