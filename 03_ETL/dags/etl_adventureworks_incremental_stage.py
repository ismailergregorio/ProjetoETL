from datetime import datetime
from uuid import uuid4

import pandas as pd
from airflow.sdk import dag, task

from ExtracaoDados.conexoes import conectar_sql_server, conectar_postgres
from ExtracaoDados.stage.gerenciar_stage import salvar_stage, buscar_stage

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
# FUNCOES AUXILIARES PARA O STAGE
# =========================================================

def gerar_batch_id(entidade, etapa):
    """Gera um identificador exclusivo para cada lote armazenado no Stage."""
    return f"{entidade}_{etapa}_{uuid4().hex}"


def salvar_lote(df, entidade, etapa):
    """Salva um DataFrame no Stage e retorna somente seu batch_id."""
    batch_id = gerar_batch_id(entidade, etapa)
    salvar_stage(df, entidade, batch_id)
    return batch_id


def maior_data(df):
    if df.empty or "ModifiedDate" not in df.columns:
        return None

    return pd.to_datetime(df["ModifiedDate"]).max().isoformat()


# =========================================================
# DEFINICAO DA DAG
# =========================================================

@dag(
    dag_id="etl_adventureworks_incremental_stage",
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    tags=["etl", "adventureworks", "incremental", "stage"],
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

            conexao_sql = conectar_sql_server()

            with conexao_sql.cursor() as cursor:
                cursor.execute("SELECT 1")
                cursor.fetchone()

            print(f"{nome_processo}: conexao SQL Server OK.")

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

        batch_id = salvar_lote(df, tabela, "extracao")

        return {
            "tabela": tabela,
            "batch_id": batch_id,
            "quantidade_extraida": len(df),
            "controle": str(controle) if controle is not None else None,
            "max_data": maior_data(df),
        }

    @task
    def validar_stage_dimensao(pacote):
        """Confere se todos os registros extraídos foram gravados no Stage."""
        tabela = pacote["tabela"]
        df_stage = buscar_stage(tabela, pacote["batch_id"])

        quantidade_esperada = pacote["quantidade_extraida"]
        quantidade_gravada = len(df_stage)

        print(f"Validando Stage da dimensão: {tabela}")
        print(f"Batch: {pacote['batch_id']}")
        print(f"Registros extraídos: {quantidade_esperada}")
        print(f"Registros recuperados do Stage: {quantidade_gravada}")

        if quantidade_gravada != quantidade_esperada:
            raise ValueError(
                f"Falha ao validar o Stage de {tabela}: "
                f"esperados {quantidade_esperada}, "
                f"recuperados {quantidade_gravada}."
            )

        print(f"Stage validado com sucesso para {tabela}.")
        return pacote

    @task
    def extrair_dim_data_task():
        df = extrair_dim_data()
        batch_id = salvar_lote(df, "dim_data", "extracao")
        return batch_id

    @task
    def extrair_fato():
        controle = buscar_ultima_execucao("fato_vendas")
        df = extrair_fato_vendas(controle)

        batch_id = salvar_lote(df, "fato_vendas", "extracao")

        return {
            "batch_id": batch_id,
            "controle": str(controle) if controle is not None else None,
            "max_data": maior_data(df),
        }

    # =====================================================
    # IDENTIFICAÇÃO DE NOVOS E ALTERADOS
    # =====================================================

    @task
    def identificar_dimensao(pacote):
        tabela = pacote["tabela"]
        df = buscar_stage(tabela, pacote["batch_id"])
        controle = pacote["controle"]

        if df.empty:
            novos = df.copy()
            alterados = df.copy()
        elif tabela == "dim_produto":
            novos, alterados = identificar_incremental_produto(df, controle)
        elif tabela == "dim_cliente":
            novos, alterados = identificar_incremental_cliente(df, controle)
        elif tabela == "dim_territorio":
            novos, alterados = identificar_incremental_territorio(df, controle)
        else:
            raise ValueError(f"Tabela não suportada na identificação: {tabela}")

        print(f"\n--- {tabela}: NOVOS ({len(novos)}) ---")
        if not novos.empty:
            print(novos.to_string(index=False))

        print(f"\n--- {tabela}: ALTERADOS ({len(alterados)}) ---")
        if not alterados.empty:
            print(alterados.to_string(index=False))

        batch_novos = salvar_lote(novos, tabela, "novos")
        batch_alterados = salvar_lote(alterados, tabela, "alterados")

        return {
            "tabela": tabela,
            "batch_novos": batch_novos,
            "batch_alterados": batch_alterados,
            "max_data": pacote["max_data"],
        }

    @task
    def transformar_data(batch_id):
        df = buscar_stage("dim_data", batch_id)

        if not df.empty:
            df = transformar_dim_data(df)

        return salvar_lote(df, "dim_data", "transformada")

    @task
    def identificar_data(batch_id):
        df = buscar_stage("dim_data", batch_id)

        if df.empty:
            novas = df.copy()
        else:
            novas = identificar_incremental_data(df)

        print(f"\n--- dim_data: NOVAS ({len(novas)}) ---")
        if not novas.empty:
            print(novas.to_string(index=False))

        return salvar_lote(novas, "dim_data", "novas")

    @task
    def identificar_fato(pacote):
        df = buscar_stage("fato_vendas", pacote["batch_id"])

        if df.empty:
            novas = df.copy()
            alteradas = df.copy()
        else:
            novas, alteradas = identificar_incremental_fato(
                df,
                pacote["controle"],
            )

        print(f"\n--- fato_vendas: NOVAS ({len(novas)}) ---")
        if not novas.empty:
            print(novas.to_string(index=False))

        print(f"\n--- fato_vendas: ALTERADAS ({len(alteradas)}) ---")
        if not alteradas.empty:
            print(alteradas.to_string(index=False))

        return {
            "batch_novos": salvar_lote(novas, "fato_vendas", "novos"),
            "batch_alterados": salvar_lote(
                alteradas,
                "fato_vendas",
                "alterados",
            ),
            "max_data": pacote["max_data"],
        }

    # =====================================================
    # TRANSFORMACAO
    # =====================================================

    @task
    def transformar_fato(resultado):
        novas = buscar_stage("fato_vendas", resultado["batch_novos"])
        alteradas = buscar_stage("fato_vendas", resultado["batch_alterados"])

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
            "batch_novos": salvar_lote(
                novas,
                "fato_vendas",
                "novos_transformados",
            ),
            "batch_alterados": salvar_lote(
                alteradas,
                "fato_vendas",
                "alterados_transformados",
            ),
            "max_data": resultado["max_data"],
        }

    # =====================================================
    # CARGA / INSERCAO E ATUALIZACAO
    # =====================================================

    @task
    def carregar_dimensao(resultado):
        """Carrega as dimensões no formato original recebido da origem."""
        tabela = resultado["tabela"]

        novos = buscar_stage(tabela, resultado["batch_novos"])
        alterados = buscar_stage(tabela, resultado["batch_alterados"])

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

        return {
            "tabela": tabela,
            "quantidade": quantidade,
            "max_data": resultado["max_data"],
        }

    @task
    def carregar_data(batch_id):
        novas = buscar_stage("dim_data", batch_id)

        if not novas.empty:
            carregar_dim_data(novas)

        print(f"dim_data: inseridos={len(novas)}")
        return len(novas)

    @task
    def carregar_fato(resultado):
        novas = buscar_stage("fato_vendas", resultado["batch_novos"])
        alteradas = buscar_stage("fato_vendas", resultado["batch_alterados"])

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
                f"{resultado_carga.get('tabela', 'dimensão')}: "
                "extração sem ModifiedDate."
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
        # 1. Testar conexões SQL Server e PostgreSQL.
        conexao_ok = testar_conexoes.override(
            task_id=f"testar_conexoes_{tabela}"
        )(tabela)

        # 2. Extrair os dados e armazená-los no Stage.
        dados = extrair_dimensao.override(
            task_id=f"extrair_{tabela}"
        )(tabela)

        # 3. Conferir se os dados foram gravados corretamente no Stage.
        stage_validado = validar_stage_dimensao.override(
            task_id=f"validar_stage_{tabela}"
        )(dados)

        # 4. Identificar novos e alterados usando os dados do Stage.
        identificados = identificar_dimensao.override(
            task_id=f"identificar_{tabela}"
        )(stage_validado)

        # 5. Carregar os registros no Data Warehouse.
        carregados = carregar_dimensao.override(
            task_id=f"carregar_{tabela}"
        )(identificados)

        # 6. Atualizar o watermark somente depois da carga.
        controle = atualizar_controle_dimensao.override(
            task_id=f"atualizar_controle_{tabela}"
        )(carregados)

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

    conexao_fato >> dados_fato

    # A fato aguarda a conclusão das dimensões e da dimensão de datas.
    [
        controle_produto,
        controle_cliente,
        controle_territorio,
        carga_data,
    ] >> dados_fato


# Registrar a DAG no Airflow
etl_adventureworks_incremental()
