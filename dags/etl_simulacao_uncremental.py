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

from ExtracaoDados.controle.buscar_controle_etl import (
    buscar_ultima_execucao,
    atualizar_ultima_execucao,
)
from ExtracaoDados.controle.buscar_chaves_dimensoes import buscar_chaves_dimensoes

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


def df_para_json(df):
    return df.to_json(orient="split", date_format="iso")


def json_para_df(dados):
    """Converte o JSON serializado pelo df_para_json() de volta para DataFrame."""
    if dados is None or dados == "":
        return pd.DataFrame()

    return pd.read_json(StringIO(dados), orient="split")


def data_maxima(df, coluna="ModifiedDate"):
    if df.empty or coluna not in df.columns:
        return None
    return pd.to_datetime(df[coluna]).max().isoformat()


def dataframe_vazio_json(df):
    return df_para_json(df.iloc[0:0])


@dag(
    dag_id="etl_adventureworks_incremental_simulacao",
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
            cursor_sql = conexao_sql.cursor()
            cursor_sql.execute("SELECT 1")
            cursor_sql.fetchone()
            cursor_sql.close()

            cursor_pg = conexao_pg.cursor()
            cursor_pg.execute("SELECT 1")
            cursor_pg.fetchone()
            cursor_pg.close()
        finally:
            conexao_sql.close()
            conexao_pg.close()

    # =========================================================
    # DIM_PRODUTO
    # =========================================================

    @task
    def extrair_produto():
        controle = buscar_ultima_execucao("dim_produto")
        df = extrair_dim_produto(controle)
        return {
            "dados": df_para_json(df),
            "controle": str(controle) if controle is not None else None,
        }

    @task
    def verificar_produto(pacote):
        df = json_para_df(pacote["dados"])
        controle = pacote["controle"]

        if df.empty:
            return {
                "novos": dataframe_vazio_json(df),
                "alterados": dataframe_vazio_json(df),
                "max_data": None,
            }

        novos, alterados = identificar_incremental_produto(df, controle)
        return {
            "novos": df_para_json(novos),
            "alterados": df_para_json(alterados),
            "max_data": data_maxima(df),
        }

    @task
    def transformar_produto(resultado):
        novos = json_para_df(resultado["novos"])
        alterados = json_para_df(resultado["alterados"])

        if not novos.empty:
            novos = transformar_dim_produto(novos)
        if not alterados.empty:
            alterados = transformar_dim_produto(alterados)

        return {
            "novos": df_para_json(novos),
            "alterados": df_para_json(alterados),
            "max_data": resultado["max_data"],
        }

    @task
    def inserir_produto(resultado):
        novos = json_para_df(resultado["novos"])
        if not novos.empty:
            carregar_dim_produto(novos, novos.iloc[0:0])
        return len(novos)

    @task
    def atualizar_produto(resultado):
        alterados = json_para_df(resultado["alterados"])
        if not alterados.empty:
            carregar_dim_produto(alterados.iloc[0:0], alterados)
        return len(alterados)

    @task
    def controle_produto(resultado, inseridos, atualizados):
        if resultado["max_data"] and inseridos + atualizados > 0:
            atualizar_ultima_execucao(
                "dim_produto",
                pd.Timestamp(resultado["max_data"]).to_pydatetime(),
            )

    # =========================================================
    # DIM_CLIENTE
    # =========================================================

    @task
    def extrair_cliente():
        controle = buscar_ultima_execucao("dim_cliente")
        df = extrair_dim_cliente(controle)
        return {
            "dados": df_para_json(df),
            "controle": str(controle) if controle is not None else None,
        }

    @task
    def verificar_cliente(pacote):
        df = json_para_df(pacote["dados"])
        if df.empty:
            return {
                "novos": dataframe_vazio_json(df),
                "alterados": dataframe_vazio_json(df),
                "max_data": None,
            }

        novos, alterados = identificar_incremental_cliente(
            df, pacote["controle"]
        )
        return {
            "novos": df_para_json(novos),
            "alterados": df_para_json(alterados),
            "max_data": data_maxima(df),
        }

    @task
    def transformar_cliente(resultado):
        novos = json_para_df(resultado["novos"])
        alterados = json_para_df(resultado["alterados"])

        if not novos.empty:
            novos = transformar_dim_cliente(novos)
        if not alterados.empty:
            alterados = transformar_dim_cliente(alterados)

        return {
            "novos": df_para_json(novos),
            "alterados": df_para_json(alterados),
            "max_data": resultado["max_data"],
        }

    @task
    def inserir_cliente(resultado):
        novos = json_para_df(resultado["novos"])
        if not novos.empty:
            carregar_dim_cliente(novos, novos.iloc[0:0])
        return len(novos)

    @task
    def atualizar_cliente(resultado):
        alterados = json_para_df(resultado["alterados"])
        if not alterados.empty:
            carregar_dim_cliente(alterados.iloc[0:0], alterados)
        return len(alterados)

    @task
    def controle_cliente(resultado, inseridos, atualizados):
        if resultado["max_data"] and inseridos + atualizados > 0:
            atualizar_ultima_execucao(
                "dim_cliente",
                pd.Timestamp(resultado["max_data"]).to_pydatetime(),
            )

    # =========================================================
    # DIM_TERRITORIO
    # =========================================================

    @task
    def extrair_territorio():
        controle = buscar_ultima_execucao("dim_territorio")
        df = extrair_dim_territorio(controle)
        return {
            "dados": df_para_json(df),
            "controle": str(controle) if controle is not None else None,
        }

    @task
    def verificar_territorio(pacote):
        df = json_para_df(pacote["dados"])
        if df.empty:
            return {
                "novos": dataframe_vazio_json(df),
                "alterados": dataframe_vazio_json(df),
                "max_data": None,
            }

        novos, alterados = identificar_incremental_territorio(
            df, pacote["controle"]
        )
        return {
            "novos": df_para_json(novos),
            "alterados": df_para_json(alterados),
            "max_data": data_maxima(df),
        }

    @task
    def transformar_territorio(resultado):
        novos = json_para_df(resultado["novos"])
        alterados = json_para_df(resultado["alterados"])

        if not novos.empty:
            novos = transformar_dim_territorio(novos)
        if not alterados.empty:
            alterados = transformar_dim_territorio(alterados)

        return {
            "novos": df_para_json(novos),
            "alterados": df_para_json(alterados),
            "max_data": resultado["max_data"],
        }

    @task
    def inserir_territorio(resultado):
        novos = json_para_df(resultado["novos"])
        if not novos.empty:
            carregar_dim_territorio(novos, novos.iloc[0:0])
        return len(novos)

    @task
    def atualizar_territorio(resultado):
        alterados = json_para_df(resultado["alterados"])
        if not alterados.empty:
            carregar_dim_territorio(alterados.iloc[0:0], alterados)
        return len(alterados)

    @task
    def controle_territorio(resultado, inseridos, atualizados):
        if resultado["max_data"] and inseridos + atualizados > 0:
            atualizar_ultima_execucao(
                "dim_territorio",
                pd.Timestamp(resultado["max_data"]).to_pydatetime(),
            )

    # =========================================================
    # DIM_DATA
    # =========================================================

    @task
    def extrair_data():
        return df_para_json(extrair_dim_data())

    @task
    def verificar_data(dados):
        df = json_para_df(dados)
        if df.empty:
            return dataframe_vazio_json(df)
        return df_para_json(identificar_incremental_data(df))

    @task
    def transformar_data(dados):
        df = json_para_df(dados)
        if not df.empty:
            df = transformar_dim_data(df)
        return df_para_json(df)

    @task
    def inserir_data(dados):
        novas = json_para_df(dados)
        if not novas.empty:
            carregar_dim_data(novas)
        return len(novas)

    # =========================================================
    # FATO_VENDAS
    # =========================================================

    @task
    def extrair_fato():
        controle = buscar_ultima_execucao("fato_vendas")
        df = extrair_fato_vendas(controle)
        return {
            "dados": df_para_json(df),
            "controle": str(controle) if controle is not None else None,
        }

    @task
    def verificar_fato(pacote):
        df = json_para_df(pacote["dados"])
        if df.empty:
            return {
                "novas": dataframe_vazio_json(df),
                "alteradas": dataframe_vazio_json(df),
                "max_data": None,
            }

        novas, alteradas = identificar_incremental_fato(
            df, pacote["controle"]
        )
        return {
            "novas": df_para_json(novas),
            "alteradas": df_para_json(alteradas),
            "max_data": data_maxima(df),
        }

    @task
    def transformar_fato(resultado):
        novas = json_para_df(resultado["novas"])
        alteradas = json_para_df(resultado["alteradas"])

        if novas.empty and alteradas.empty:
            return {
                "novas": df_para_json(novas),
                "alteradas": df_para_json(alteradas),
                "max_data": resultado["max_data"],
            }

        (
            df_produto,
            df_cliente,
            df_territorio,
            df_data,
        ) = buscar_chaves_dimensoes()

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

        for df in (novas, alteradas):
            if not df.empty and df[colunas_chave].isna().any().any():
                raise ValueError(
                    "Carga da fato cancelada: venda sem chave de dimensão."
                )

        return {
            "novas": df_para_json(novas),
            "alteradas": df_para_json(alteradas),
            "max_data": resultado["max_data"],
        }

    @task
    def inserir_fato(resultado):
        novas = json_para_df(resultado["novas"])
        alteradas = json_para_df(resultado["alteradas"])

        if not novas.empty or not alteradas.empty:
            carregar_fato_vendas(novas, alteradas)

        return len(novas) + len(alteradas)

    @task
    def controle_fato(resultado, quantidade_carregada):
        if resultado["max_data"] and quantidade_carregada > 0:
            atualizar_ultima_execucao(
                "fato_vendas",
                pd.Timestamp(resultado["max_data"]).to_pydatetime(),
            )

    # =========================================================
    # ENCADEAMENTO DAS TAREFAS
    # =========================================================

    conexoes = testar_conexoes()

    # Produto
    p_extraido = extrair_produto()
    p_verificado = verificar_produto(p_extraido)
    p_transformado = transformar_produto(p_verificado)
    p_inserido = inserir_produto(p_transformado)
    p_atualizado = atualizar_produto(p_transformado)
    p_controle = controle_produto(p_transformado, p_inserido, p_atualizado)

    # Cliente
    c_extraido = extrair_cliente()
    c_verificado = verificar_cliente(c_extraido)
    c_transformado = transformar_cliente(c_verificado)
    c_inserido = inserir_cliente(c_transformado)
    c_atualizado = atualizar_cliente(c_transformado)
    c_controle = controle_cliente(c_transformado, c_inserido, c_atualizado)

    # Território
    t_extraido = extrair_territorio()
    t_verificado = verificar_territorio(t_extraido)
    t_transformado = transformar_territorio(t_verificado)
    t_inserido = inserir_territorio(t_transformado)
    t_atualizado = atualizar_territorio(t_transformado)
    t_controle = controle_territorio(t_transformado, t_inserido, t_atualizado)

    # Data
    d_extraida = extrair_data()
    d_verificada = verificar_data(d_extraida)
    d_transformada = transformar_data(d_verificada)
    d_inserida = inserir_data(d_transformada)

    conexoes >> [
        p_extraido,
        c_extraido,
        t_extraido,
        d_extraida,
    ]

    # A fato só inicia após as dimensões concluírem inserção/atualização
    # e seus controles incrementais.
    dimensoes_concluidas = [
        p_controle,
        c_controle,
        t_controle,
        d_inserida,
    ]

    f_extraida = extrair_fato()
    f_verificada = verificar_fato(f_extraida)
    f_transformada = transformar_fato(f_verificada)
    f_carregada = inserir_fato(f_transformada)
    f_controle = controle_fato(f_transformada, f_carregada)

    dimensoes_concluidas >> f_extraida


etl_adventureworks_incremental()