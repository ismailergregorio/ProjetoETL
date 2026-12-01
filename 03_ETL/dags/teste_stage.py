
from datetime import datetime

import pandas as pd

from airflow.sdk import dag, task

from ExtracaoDados.stage.gerenciar_stage import (
    salvar_stage,
    buscar_stage
)

from ExtracaoDados.conexoes import conectar_postgres


@dag(
    dag_id="teste_stage_temporario",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["teste", "stage"]
)
def teste_stage_temporario():

    @task
    def validar_stage():

        entidade = "__teste_stage__"
        batch_id = "teste_manual_stage_001"

        df = pd.DataFrame({
            "ProductID": [999999],
            "Name": ["TESTE_STAGE"],
            "ModifiedDate": [
                pd.Timestamp("2026-12-01 00:00:00")
            ]
        })

        try:
            print("Gravando dados no Stage...")

            quantidade = salvar_stage(
                df, entidade, batch_id
            )

            print(f"Registros gravados: {quantidade}")

            print("Recuperando dados do Stage...")

            resultado = buscar_stage(
                entidade, batch_id
            )

            print(resultado.to_string(index=False))

            assert len(resultado) == 1
            assert resultado.iloc[0]["Name"] == "TESTE_STAGE"

            print("TESTE CONCLUIDO COM SUCESSO!")

        finally:
            conexao = conectar_postgres()

            try:
                with conexao.cursor() as cursor:
                    cursor.execute(
                        """
                        DELETE FROM staging.registros
                        WHERE entidade = %s
                        AND batch_id = %s
                        """,
                        (entidade, batch_id)
                    )

                conexao.commit()
                print("Registro de teste removido.")

            finally:
                conexao.close()

    validar_stage()


teste_stage_temporario()
