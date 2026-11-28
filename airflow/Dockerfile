FROM astrocrpublic.azurecr.io/runtime:3.3-11

# dbt runs from its own virtualenv to keep its dependencies separate from Airflow's
RUN python -m venv dbt_venv && \
    dbt_venv/bin/pip install --no-cache-dir "dbt-core>=1.10.5,<2" "dbt-snowflake>=1.10,<2"
