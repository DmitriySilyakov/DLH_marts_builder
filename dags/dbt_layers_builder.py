from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime


DBT_COMMAND = (
    'docker exec dbt bash -c '
    '"cd /usr/app/iceberg_layers && '
    'dbt run --select tag:{layer} --profiles-dir /usr/app"'
)


with DAG(
    dag_id = "dbt_layers_building",
    description="building core and marts on DBT",
    start_date=datetime(2024, 1, 1),
    schedule='@hourly',
    catchup=False,
    tags=["dbt", "DLH", "marts", "silver"]
) as dag:
    building_silver = BashOperator(
        task_id="build_silver",
        bash_command=DBT_COMMAND.format(layer="silver"),
    )

    building_gold = BashOperator(
        task_id="build_gold",
        bash_command=DBT_COMMAND.format(layer="gold"),
    )

building_silver >> building_gold