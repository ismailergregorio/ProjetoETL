from datetime import datetime
from io import StringIO

import pandas as pd
from airflow.decorators import dag, task

from ExtracaoDados.conexoes import conectar_sql_server, conectar_postgres

from ExtracaoDados.Extrair.extrair_dim_produto import extrair_dim_produto
from ExtracaoDados.Extrair.extrair_dim_cliente import extrair_dim_cliente
from ExtracaoDados.Extrair.extrair_dim_territorio import extrair_dim_territorio
from ExtracaoDados.Extrair.extrair_dim_data import extrair_dim_data
from ExtracaoDados.Extrair.extrair_fato_vendas import extrair_fato_vendas

from ExtracaoDados.controle.buscar_chaves_dimensoes import buscar_chaves_dimensoes
from ExtracaoDados.controle.buscar_controle_etl import (
    buscar_ultima_execucao,
    atualizar_ultima_execucao,
)

from ExtracaoDados.identificador_incremental.identificar_incremental_produto import identificar_incremental_produto
from ExtracaoDados.identificador_incremental.identificar_incremental_cliente import identificar_incremental_cliente
from ExtracaoDados.identificador_incremental.identificar_incremental_territorio import identificar_incremental_territorio
from ExtracaoDados.identificador_incremental.identificar_incremental_data import identificar_incremental_data
from ExtracaoDados.identificador_incremental.identificar_incremental_fato import identificar_incremental_fato

from ExtracaoDados.transformacao.transformar_dim_produto import transformar_dim_produto
from ExtracaoDados.transformacao.transformar_dim_cliente import transformar_dim_cliente
from ExtracaoDados.transformacao.transformar_dim_territorio import transformar_dim_territorio
from ExtracaoDados.transformacao.transformar_dim_data import transformar_dim_data
from ExtracaoDados.transformacao.transformar_fato_vendas import transformar_fato_vendas

from ExtracaoDados.carregamento.carregar_dim_produto import carregar_dim_produto
from ExtracaoDados.carregamento.carregar_dim_cliente import carregar_dim_cliente
from ExtracaoDados.carregamento.carregar_dim_territorio import carregar_dim_territorio
from ExtracaoDados.carregamento.carregar_dim_data import carregar_dim_data
from ExtracaoDados.carregamento.carregar_fato_vendas import carregar_fato_vendas


# XCom recebe JSON em vez de DataFrame.
def df_para_json(df):
    return df.to_json(orient="split", date_format="iso")


def json_para_df(dados):
    if not dados:
        return pd.DataFrame()
    return pd.read_json(StringIO(dados), orient="split")


def json_vazio(df):
    return df_para_json(df.iloc[0:0])


def maior_data(df):
    if df.empty or "ModifiedDate" not in df.columns:
        return None
    return pd.to_datetime(df["ModifiedDate"]).max().isoformat()


@dag(
    dag_id="etl_adventureworks_incremental",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["etl", "adventureworks", "incremental"],
)
def etl_adventureworks_incremental():

    @task
    def testar_conexoes():
        conexao_sql = conectar_sql_server()
        conexao_pg = conectar_postgres()

        try:
            with conexao_sql.cursor() as cursor:
                cursor.execute("SELECT 1")
                cursor.fetchone()

            with conexao_pg.cursor() as cursor:
                cursor.execute("SELECT 1")
                cursor.fetchone()
        finally:
            conexao_sql.close()
            conexao_pg.close()

    # =========================================================
    # EXTRAÇÃO
    # =========================================================

    @task
    def extrair_dimensao(tabela):
        controle = buscar_ultima_execucao(tabela)

        if tabela == "dim_produto":
            df = extrair_dim_produto(controle)
        elif tabela == "dim_cliente":
            df = extrair_dim_cliente(controle)
        elif tabela == "dim_territorio":
            df = extrair_dim_territorio(controle)
        else:
            raise ValueError(f"Tabela não suportada na extração: {tabela}")

        return {
            "tabela": tabela,
            "dados": df_para_json(df),
            "controle": str(controle) if controle is not None else None,
        }

    @task
    def extrair_dim_data_task():
        return df_para_json(extrair_dim_data())

    @task
    def extrair_fato():
        controle = buscar_ultima_execucao("fato_vendas")
        df = extrair_fato_vendas(controle)

        return {
            "dados": df_para_json(df),
            "controle": str(controle) if controle is not None else None,
        }

    # =========================================================
    # IDENTIFICAÇÃO DE NOVOS E ALTERADOS
    # =========================================================

    @task
    def identificar_dimensao(pacote):
        tabela = pacote["tabela"]
        df = json_para_df(pacote["dados"])
        controle = pacote["controle"]

        if df.empty:
            return {
                "tabela": tabela,
                "novos": json_vazio(df),
                "alterados": json_vazio(df),
                "max_data": None,
            }

        if tabela == "dim_produto":
            novos, alterados = identificar_incremental_produto(df, controle)
        elif tabela == "dim_cliente":
            novos, alterados = identificar_incremental_cliente(df, controle)
        elif tabela == "dim_territorio":
            novos, alterados = identificar_incremental_territorio(df, controle)
        else:
            raise ValueError(f"Tabela não suportada na identificação: {tabela}")

        print(f"\n--- {tabela}: NOVOS ({len(novos)}) ---")
        print(novos.to_string(index=False))
        print(f"\n--- {tabela}: ALTERADOS ({len(alterados)}) ---")
        print(alterados.to_string(index=False))

        return {
            "tabela": tabela,
            "novos": df_para_json(novos),
            "alterados": df_para_json(alterados),
            "max_data": maior_data(df),
        }

    @task
    def identificar_data(dados):
        df = json_para_df(dados)

        if df.empty:
            return json_vazio(df)

        novas = identificar_incremental_data(df)
        print(f"\n--- dim_data: NOVAS ({len(novas)}) ---")
        print(novas.to_string(index=False))
        return df_para_json(novas)

    @task
    def identificar_fato(pacote):
        df = json_para_df(pacote["dados"])

        if df.empty:
            return {
                "novas": json_vazio(df),
                "alteradas": json_vazio(df),
                "max_data": None,
            }

        novas, alteradas = identificar_incremental_fato(
            df, pacote["controle"]
        )

        print(f"\n--- fato_vendas: NOVAS ({len(novas)}) ---")
        print(novas.to_string(index=False))
        print(f"\n--- fato_vendas: ALTERADAS ({len(alteradas)}) ---")
        print(alteradas.to_string(index=False))

        return {
            "novas": df_para_json(novas),
            "alteradas": df_para_json(alteradas),
            "max_data": maior_data(df),
        }

    # =========================================================
    # TRANSFORMAÇÃO
    # =========================================================

    @task
    def transformar_dimensao(resultado):
        tabela = resultado["tabela"]
        novos = json_para_df(resultado["novos"])
        alterados = json_para_df(resultado["alterados"])

        if tabela == "dim_produto":
            transformar = transformar_dim_produto
        elif tabela == "dim_cliente":
            transformar = transformar_dim_cliente
        elif tabela == "dim_territorio":
            transformar = transformar_dim_territorio
        else:
            raise ValueError(f"Tabela não suportada na transformação: {tabela}")

        if not novos.empty:
            novos = transformar(novos)
        if not alterados.empty:
            alterados = transformar(alterados)

        return {
            "tabela": tabela,
            "novos": df_para_json(novos),
            "alterados": df_para_json(alterados),
            "max_data": resultado["max_data"],
        }

    @task
    def transformar_data(dados):
        df = json_para_df(dados)
        if not df.empty:
            df = transformar_dim_data(df)
        return df_para_json(df)

    @task
    def transformar_fato(resultado):
        novas = json_para_df(resultado["novas"])
        alteradas = json_para_df(resultado["alteradas"])

        if novas.empty and alteradas.empty:
            return resultado

        df_produto, df_cliente, df_territorio, df_data = (
            buscar_chaves_dimensoes()
        )

        if not novas.empty:
            novas = transformar_fato_vendas(
                novas, df_produto, df_cliente, df_territorio, df_data
            )

        if not alteradas.empty:
            alteradas = transformar_fato_vendas(
                alteradas, df_produto, df_cliente, df_territorio, df_data
            )

        colunas_chave = [
            "produto_key",
            "cliente_key",
            "territorio_key",
            "data_key",
        ]

        for dados in (novas, alteradas):
            if not dados.empty and dados[colunas_chave].isna().any().any():
                raise ValueError(
                    "Carga da fato cancelada: venda sem chave de dimensão."
                )

        return {
            "novas": df_para_json(novas),
            "alteradas": df_para_json(alteradas),
            "max_data": resultado["max_data"],
        }

    # =========================================================
    # CARGA / INSERÇÃO E ATUALIZAÇÃO
    # =========================================================

    @task
    def carregar_dimensao(resultado):
        tabela = resultado["tabela"]
        novos = json_para_df(resultado["novos"])
        alterados = json_para_df(resultado["alterados"])

        if novos.empty and alterados.empty:
            print(f"Nenhum registro para carregar em {tabela}.")
            return {"tabela": tabela, "quantidade": 0}

        if tabela == "dim_produto":
            carregar_dim_produto(novos, alterados)
        elif tabela == "dim_cliente":
            carregar_dim_cliente(novos, alterados)
        elif tabela == "dim_territorio":
            carregar_dim_territorio(novos, alterados)

        quantidade = len(novos) + len(alterados)
        print(
            f"{tabela}: inseridos={len(novos)}, "
            f"atualizados={len(alterados)}, total={quantidade}"
        )

        return {
            "tabela": tabela,
            "quantidade": quantidade,
            "max_data": resultado["max_data"],
        }

    @task
    def carregar_data(dados):
        novas = json_para_df(dados)
        if not novas.empty:
            carregar_dim_data(novas)

        print(f"dim_data: inseridos={len(novas)}")
        return len(novas)

    @task
    def carregar_fato(resultado):
        novas = json_para_df(resultado["novas"])
        alteradas = json_para_df(resultado["alteradas"])

        if not novas.empty or not alteradas.empty:
            carregar_fato_vendas(novas, alteradas)

        quantidade = len(novas) + len(alteradas)
        print(
            f"fato_vendas: inseridos={len(novas)}, "
            f"atualizados={len(alteradas)}, total={quantidade}"
        )

        return {
            "quantidade": quantidade,
            "max_data": resultado["max_data"],
        }

    # =========================================================
    # ATUALIZAÇÃO DO WATERMARK
    # =========================================================

    @task
    def atualizar_controle_dimensao(resultado_carga):
        if (
            resultado_carga
            and resultado_carga.get("max_data")
            and resultado_carga["quantidade"] > 0
        ):
            atualizar_ultima_execucao(
                resultado_carga["tabela"],
                pd.Timestamp(resultado_carga["max_data"]).to_pydatetime(),
            )

    @task
    def atualizar_controle_fato(resultado_carga):
        if (
            resultado_carga["max_data"]
            and resultado_carga["quantidade"] > 0
        ):
            atualizar_ultima_execucao(
                "fato_vendas",
                pd.Timestamp(resultado_carga["max_data"]).to_pydatetime(),
            )

    # =========================================================
    # ENCADEAMENTO
    # =========================================================

    conexoes_ok = testar_conexoes()

    # Dimensões com carga incremental
    for tabela in ["dim_produto", "dim_cliente", "dim_territorio"]:
        pacote = extrair_dimensao.override(task_id=f"extrair_{tabela}")(tabela)
        identificado = identificar_dimensao.override(
            task_id=f"identificar_{tabela}"
        )(pacote)
        transformado = transformar_dimensao.override(
            task_id=f"transformar_{tabela}"
        )(identificado)
        carregado = carregar_dimensao.override(
            task_id=f"carregar_{tabela}"
        )(transformado)
        controle = atualizar_controle_dimensao.override(
            task_id=f"atualizar_controle_{tabela}"
        )(carregado)

        conexoes_ok >> pacote

    # Dimensão de datas
    dados_data = extrair_dim_data_task()
    identificacao_data = identificar_data(dados_data)
    transformacao_data = transformar_data(identificacao_data)
    carga_data = carregar_data(transformacao_data)

    conexoes_ok >> dados_data

    # Fato só começa após as dimensões terminarem suas cargas.
    pacote_fato = extrair_fato()
    identificacao_fato = identificar_fato(pacote_fato)
    transformacao_fato_task = transformar_fato(identificacao_fato)
    carga_fato = carregar_fato(transformacao_fato_task)
    controle_fato = atualizar_controle_fato(carga_fato)

    # A dependência explícita garante que as dimensões estejam carregadas
    # antes de buscar suas chaves para transformar a fato.
    [controle, carga_data] >> pacote_fato


etl_adventureworks_incremental()