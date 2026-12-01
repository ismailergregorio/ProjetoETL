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

from ExtracaoDados.identificador_incremental.identificar_incremental_produto import (
    identificar_incremental_produto,
)
from ExtracaoDados.identificador_incremental.identificar_incremental_cliente import (
    identificar_incremental_cliente,
)
from ExtracaoDados.identificador_incremental.identificar_incremental_territorio import (
    identificar_incremental_territorio,
)
from ExtracaoDados.identificador_incremental.identificar_incremental_data import (
    identificar_incremental_data,
)
from ExtracaoDados.identificador_incremental.identificar_incremental_fato import (
    identificar_incremental_fato,
)

from ExtracaoDados.transformacao.transformar_dim_data import transformar_dim_data
from ExtracaoDados.transformacao.transformar_fato_vendas import transformar_fato_vendas

from ExtracaoDados.carregamento.carregar_dim_produto import carregar_dim_produto
from ExtracaoDados.carregamento.carregar_dim_cliente import carregar_dim_cliente
from ExtracaoDados.carregamento.carregar_dim_territorio import carregar_dim_territorio
from ExtracaoDados.carregamento.carregar_dim_data import carregar_dim_data
from ExtracaoDados.carregamento.carregar_fato_vendas import carregar_fato_vendas


# =========================================================
# FUNCOES AUXILIARES PARA O XCOM
# =========================================================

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


# =========================================================
# DEFINICAO DA DAG
# =========================================================

@dag(
    dag_id="etl_adventureworks_incremental",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["etl", "adventureworks", "incremental"],
)
def etl_adventureworks_incremental():

    # =====================================================
    # TESTE INDIVIDUAL DE CONEXAO
    # =====================================================

    @task
    def testar_conexoes(nome_processo):
        conexao_sql = None
        conexao_pg = None

        try:
            print(f"Iniciando teste de conexao: {nome_processo}")

            # Testar SQL Server
            conexao_sql = conectar_sql_server()

            with conexao_sql.cursor() as cursor:
                cursor.execute("SELECT 1")
                cursor.fetchone()

            print(f"{nome_processo}: conexao SQL Server OK.")

            # Testar PostgreSQL
            conexao_pg = conectar_postgres()

            with conexao_pg.cursor() as cursor:
                cursor.execute("SELECT 1")
                cursor.fetchone()

            print(f"{nome_processo}: conexao PostgreSQL OK.")
            print(f"{nome_processo}: todos os testes de conexao foram aprovados.")

        finally:
            if conexao_sql is not None:
                conexao_sql.close()

            if conexao_pg is not None:
                conexao_pg.close()

    # =====================================================
    # EXTRAÇÃO
    # =====================================================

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

    # =====================================================
    # IDENTIFICAÇÃO DE NOVOS E ALTERADOS
    # =====================================================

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

        novas, alteradas = identificar_incremental_fato(df, pacote["controle"])

        print(f"\n--- fato_vendas: NOVAS ({len(novas)}) ---")
        print(novas.to_string(index=False))
        print(f"\n--- fato_vendas: ALTERADAS ({len(alteradas)}) ---")
        print(alteradas.to_string(index=False))

        return {
            "novas": df_para_json(novas),
            "alteradas": df_para_json(alteradas),
            "max_data": maior_data(df),
        }

    # =====================================================
    # TRANSFORMACAO
    # =====================================================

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

        df_produto, df_cliente, df_territorio, df_data = buscar_chaves_dimensoes()

        if not novas.empty:
            novas = transformar_fato_vendas(
                novas,
                df_produto,
                df_cliente,
                df_territorio,
                df_data,
            )

        if not alteradas.empty:
            alteradas = transformar_fato_vendas(
                alteradas,
                df_produto,
                df_cliente,
                df_territorio,
                df_data,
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

    # =====================================================
    # CARGA / INSERCAO E ATUALIZACAO
    # =====================================================

    @task
    def carregar_dimensao(resultado):
        """Carrega produto, cliente e território no formato ORIGINAL da origem.

        Os carregadores existentes esperam colunas como ProductID,
        CustomerID e TerritoryID. Portanto, não transformar estes DataFrames.
        """
        tabela = resultado["tabela"]
        novos = json_para_df(resultado["novos"])
        alterados = json_para_df(resultado["alterados"])

        if novos.empty and alterados.empty:
            print(f"Nenhum registro novo ou alterado para carregar em {tabela}.")
            return {
                "tabela": tabela,
                "quantidade": 0,
                "max_data": resultado["max_data"],
            }

        if tabela == "dim_produto":
            carregar_dim_produto(novos, alterados)
        elif tabela == "dim_cliente":
            carregar_dim_cliente(novos, alterados)
        elif tabela == "dim_territorio":
            carregar_dim_territorio(novos, alterados)
        else:
            raise ValueError(f"Tabela não suportada na carga: {tabela}")

        quantidade = len(novos) + len(alterados)
        print(
            f"{tabela}: inseridos={len(novos)}, "
            f"atualizados={len(alterados)}, total={quantidade}"
        )

        # max_data representa o maior ModifiedDate extraído, não apenas
        # o maior ModifiedDate dos registros que mudaram.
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

    # =====================================================
    # ATUALIZACAO DO WATERMARK
    # =====================================================

    @task
    def atualizar_controle_dimensao(resultado_carga):
        if resultado_carga and resultado_carga.get("max_data"):
            atualizar_ultima_execucao(
                resultado_carga["tabela"],
                pd.Timestamp(resultado_carga["max_data"]).to_pydatetime(),
            )

            print(
                f"Watermark atualizado: {resultado_carga['tabela']} "
                f"-> {resultado_carga['max_data']}"
            )
        else:
            print(
                f"Watermark não atualizado para "
                f"{resultado_carga.get('tabela', 'dimensão')}: extração sem ModifiedDate."
            )

    @task
    def atualizar_controle_fato(resultado_carga):
        if resultado_carga["max_data"] and resultado_carga["quantidade"] > 0:
            atualizar_ultima_execucao(
                "fato_vendas",
                pd.Timestamp(resultado_carga["max_data"]).to_pydatetime(),
            )

            print(
                f"Watermark atualizado: fato_vendas "
                f"-> {resultado_carga['max_data']}"
            )
        else:
            print("Watermark da fato_vendas não atualizado: sem registros carregados.")

    # =====================================================
    # FUNCAO AUXILIAR PARA PROCESSAR CADA DIMENSAO
    # =====================================================

    def processar_dimensao(tabela):
        # 1. Testar conexões SQL Server e PostgreSQL desta dimensão.
        conexao_ok = testar_conexoes.override(
            task_id=f"testar_conexoes_{tabela}"
        )(tabela)

        # 2. Extrair usando o Watermark da dimensão.
        dados = extrair_dimensao.override(
            task_id=f"extrair_{tabela}"
        )(tabela)

        # 3. Separar registros novos e alterados.
        identificados = identificar_dimensao.override(
            task_id=f"identificar_{tabela}"
        )(dados)

        # 4. Carregar DIRETAMENTE os DataFrames originais.
        # Não chamar transformar_dim_produto/cliente/territorio.
        carregados = carregar_dimensao.override(
            task_id=f"carregar_{tabela}"
        )(identificados)

        # 5. Atualizar o Watermark somente depois da carga concluir.
        controle = atualizar_controle_dimensao.override(
            task_id=f"atualizar_controle_{tabela}"
        )(carregados)

        # A conexão aprovada é pré-requisito da extração.
        conexao_ok >> dados

        return controle

    # =====================================================
    # ENCADEAMENTO DA DAG
    # =====================================================

    # 1. PROCESSAR DIMENSÕES
    controle_produto = processar_dimensao("dim_produto")
    controle_cliente = processar_dimensao("dim_cliente")
    controle_territorio = processar_dimensao("dim_territorio")

    # 2. PROCESSAR DIMENSÃO DE DATAS
    conexao_data = testar_conexoes.override(
        task_id="testar_conexoes_dim_data"
    )("dim_data")

    dados_data = extrair_dim_data_task()
    transformacao_data = transformar_data(dados_data)
    identificacao_data = identificar_data(transformacao_data)
    carga_data = carregar_data(identificacao_data)

    # A extração de datas aguarda seu próprio teste.
    # A transformação ocorre antes da identificação, como no simulador.
    conexao_data >> dados_data

    # 3. PROCESSAR FATO DE VENDAS
    conexao_fato = testar_conexoes.override(
        task_id="testar_conexoes_fato_vendas"
    )("fato_vendas")

    dados_fato = extrair_fato()
    identificacao_fato = identificar_fato(dados_fato)
    transformacao_fato_task = transformar_fato(identificacao_fato)
    carga_fato = carregar_fato(transformacao_fato_task)
    controle_fato = atualizar_controle_fato(carga_fato)

    # A extração da fato aguarda seu próprio teste de conexão
    conexao_fato >> dados_fato

    # A fato também aguarda a conclusão dos controles das dimensões
    # e a carga da dimensão de datas.
    [
        controle_produto,
        controle_cliente,
        controle_territorio,
        carga_data,
    ] >> dados_fato


# Registrar a DAG no Airflow
etl_adventureworks_incremental()
