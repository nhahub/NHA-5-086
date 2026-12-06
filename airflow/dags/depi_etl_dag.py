import os

import pendulum
from airflow.operators.python import PythonOperator

from airflow import DAG

PROJECT = "/opt/airflow/project"
NOTEBOOKS = [
    "users",
    "products",
    "distribution_centers",
    "inventory_items",
    "orders",
    "order_items",
    "events",
]


def run_notebook(nb, ds):
    import papermill as pm

    out_dir = f"{PROJECT}/notebooks/runs/{ds}"
    os.makedirs(out_dir, exist_ok=True)
    pm.execute_notebook(
        f"{PROJECT}/notebooks/{nb}.ipynb",
        f"{out_dir}/{nb}.ipynb",
        cwd=f"{PROJECT}/notebooks",
        kernel_name="python3",
    )


def check_parquet():
    missing = [
        nb
        for nb in NOTEBOOKS
        if not os.path.exists(f"{PROJECT}/cleaned_data/{nb}.parquet")
        or os.path.getsize(f"{PROJECT}/cleaned_data/{nb}.parquet") == 0
    ]
    if missing:
        raise FileNotFoundError(f"missing or empty parquet: {missing}")


def load_silver():
    from depi_project.etl.silver.load_script import main

    main()


def send_to_kafka():
    from depi_project.streaming.producer import main
    main()


def read_from_kafka():
    from depi_project.streaming.consumer import main
    main()


with DAG(
    dag_id="depi_notebooks_to_silver",
    start_date=pendulum.datetime(2026, 11, 1, tz="Africa/Cairo"),
    schedule="0 2 * * *",
    catchup=False,
    max_active_tasks=3,
    default_args={
        "owner": "amr",
        "retries": 1,
        "retry_delay": pendulum.duration(minutes=2),
    },
    tags=["depi", "etl"],
) as dag:

    notebook_tasks = [
        PythonOperator(
            task_id=f"run_{nb}",
            python_callable=run_notebook,
            op_kwargs={"nb": nb},
        )
        for nb in NOTEBOOKS
    ]

    check = PythonOperator(task_id="check_parquet_files", python_callable=check_parquet)
    load = PythonOperator(task_id="load_silver", python_callable=load_silver)

    kafka_send = PythonOperator(task_id="send_to_kafka", python_callable=send_to_kafka)
    kafka_read = PythonOperator(task_id="read_from_kafka", python_callable=read_from_kafka)

    notebook_tasks >> check >> load >> kafka_send >> kafka_read
