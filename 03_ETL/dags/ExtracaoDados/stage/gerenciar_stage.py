
import json
import pandas as pd

from ExtracaoDados.conexoes import conectar_sql_server, conectar_postgres


def salvar_stage(df, entidade, batch_id):
    """
    Armazena os dados extraídos na área Stage.
    """

    if df.empty:
        print(f"{entidade}: nenhum registro para armazenar.")
        return 0

    conexao = conectar_postgres()

    try:
        with conexao.cursor() as cursor:

            # Evitar duplicidade em caso de reprocessamento
            cursor.execute(
                """
                DELETE FROM staging.registros
                WHERE entidade = %s
                  AND batch_id = %s
                """,
                (entidade, batch_id)
            )

            registros = json.loads(
                df.to_json(
                    orient="records",
                    date_format="iso"
                )
            )

            for registro in registros:

                modified_date = registro.get("ModifiedDate")

                cursor.execute(
                    """
                    INSERT INTO staging.registros (
                        entidade,
                        batch_id,
                        registro,
                        modified_date
                    )
                    VALUES (%s, %s, %s::jsonb, %s)
                    """,
                    (
                        entidade,
                        batch_id,
                        json.dumps(registro, ensure_ascii=False),
                        modified_date
                    )
                )

        conexao.commit()

        print(
            f"Stage: {len(registros)} registros "
            f"armazenados para {entidade}."
        )

        return len(registros)

    except Exception:
        conexao.rollback()
        raise

    finally:
        conexao.close()


def buscar_stage(entidade, batch_id):
    """
    Recupera os dados armazenados no Stage.
    """

    conexao = conectar_postgres()

    try:
        with conexao.cursor() as cursor:

            cursor.execute(
                """
                SELECT registro
                FROM staging.registros
                WHERE entidade = %s
                  AND batch_id = %s
                ORDER BY id
                """,
                (entidade, batch_id)
            )

            resultados = cursor.fetchall()

        registros = [
            linha[0] for linha in resultados
        ]

        if not registros:
            return pd.DataFrame()

        return pd.DataFrame(registros)

    finally:
        conexao.close()
