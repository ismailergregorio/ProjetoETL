from datetime import datetime

from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator


def hello_world():
    print("================================")
    print("HELLO WORLD - DAG EXECUTADA!")
    print("================================")
    print("============kieit====================")

    return "Hello World executado com sucesso!"


with DAG(
    dag_id="hello_world",
    description="Minha primeira DAG com Python",
    start_date=datetime(2026, 10, 31),
    schedule=None,
    catchup=False,
    tags=["teste"],
) as dag:

    tarefa_hello = PythonOperator(
        task_id="executar_hello_world",
        python_callable=hello_world,
    )
