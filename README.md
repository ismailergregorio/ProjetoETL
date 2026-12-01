# Data Warehouse de Vendas – AdventureWorks2016

Projeto acadêmico de construção de um **Data Warehouse de Vendas** utilizando a base AdventureWorks2016, com modelagem dimensional, processo ETL incremental e orquestração de tarefas com Apache Airflow.

## 🎯 Objetivo

Desenvolver uma estrutura analítica capaz de organizar os dados de vendas do AdventureWorks2016, permitindo consultas gerenciais e análise de indicadores comerciais por meio de um modelo dimensional Star Schema.

## 🛠️ Tecnologias utilizadas

- **Microsoft SQL Server:** banco de dados de origem.
- **PostgreSQL:** armazenamento do Data Warehouse.
- **Python:** desenvolvimento das rotinas ETL.
- **Pandas:** tratamento e manipulação dos dados.
- **PyODBC:** conexão com SQL Server.
- **Psycopg2:** conexão com PostgreSQL.
- **Apache Airflow:** orquestração da pipeline.
- **Docker:** execução do ambiente de banco de dados.

## 🏗️ Arquitetura do projeto

A solução utiliza duas estruturas principais no PostgreSQL:

- **staging:** armazenamento temporário dos dados extraídos, organizados por entidade e lote (`batch_id`).
- **dw:** armazenamento do modelo dimensional, incluindo dimensões, tabela fato e controle das execuções ETL.

O modelo dimensional segue a arquitetura **Star Schema**, composto por uma tabela fato de vendas e dimensões de data, produto, cliente e território.

## 📂 Estrutura do repositório

```text
ProjetoETL/
│
├── 01_MODELO_DW/
│   ├── historico/
│   ├── Fluxo_OLTP_ETL_DW_KPIs.png
│   ├── New_modelo_fisico_dw.sql
│   └── Star_Schema_Final.png
│
├── 02_KPIS_SQL/
│   ├── Resultado_KPI.sql
│   ├── Top10KPIsValidacao_do_modelo_multidimensional.sql
│   └── Validacao_KPIs_AdventureWorks_SQLServer.sql
│
├── 03_ETL/
│   ├── dags/
│   ├── ExtracaoDados/
│   │   ├── carregamento/
│   │   ├── controle/
│   │   ├── Extrair/
│   │   ├── identificador_incremental/
│   │   ├── simulacao/
│   │   ├── stage/
│   │   ├── testes/
│   │   └── transformacao/
│   ├── conexoes.py
│   ├── main.py
│   ├── preencher_controle_fato.py
│   ├── etl_adventureworks_incremental_stage.py
│   ├── etl_adventureworks_incremental.py
│   ├── etl_simulacao_incremental.py
│   ├── requirements.txt
│   ├── .env.exemplo
│   └── docker-compose.yml
│
└── 04_DOCUMENTO/
    ├── Artigo_Data_Warehouse.docx
    └── Imagens e evidências do projeto
```

## 🔄 Funcionamento da ETL incremental

O processamento segue as seguintes etapas:

1. Verificação da conexão com SQL Server e PostgreSQL.
2. Recuperação do último watermark registrado.
3. Extração dos registros novos ou modificados.
4. Armazenamento temporário dos dados no Stage.
5. Identificação e validação dos registros extraídos.
6. Transformação e carga das dimensões.
7. Carga da tabela fato após a conclusão das dimensões.
8. Atualização do controle incremental.
9. Validação dos dados e indicadores.

O campo `ModifiedDate` é utilizado para identificar alterações nas entidades aplicáveis. O controle persistente é armazenado na tabela `dw.controle_etl`.

## 📊 Indicadores de desempenho (KPIs)

O projeto contempla dez indicadores para análise comercial, utilizando consultas SQL sobre o modelo dimensional.

As análises permitem avaliar aspectos como:

- Receita de vendas.
- Quantidade de itens vendidos.
- Número de pedidos.
- Ticket médio.
- Descontos concedidos.
- Margem bruta.
- Desempenho por produto.
- Desempenho por território.

Os scripts de consulta e validação estão disponíveis na pasta `02_KPIS_SQL`.

## ⚙️ Configuração do ambiente

Para executar o projeto, são necessários:

- Python e suas dependências.
- Docker e Docker Compose.
- Microsoft SQL Server com a base AdventureWorks2016.
- PostgreSQL.
- Apache Airflow.

### 1. Configurar as variáveis de ambiente

Utilize o arquivo `.env.exemplo` como referência para configurar as credenciais e conexões dos bancos de dados.

**Importante:** não disponibilize senhas ou credenciais reais no repositório.

### 2. Instalar as dependências

Na pasta `03_ETL`, instale as bibliotecas relacionadas ao projeto:

```bash
pip install -r requirements.txt
```

### 3. Configurar o ambiente Docker

Utilize o arquivo `docker-compose.yml` para configurar e iniciar os serviços definidos para o ambiente.

### 4. Executar a pipeline

Configure as conexões necessárias no Airflow e disponibilize as DAGs da pasta `03_ETL/dags` para execução.

Consulte os arquivos de configuração e o código-fonte para identificar os parâmetros específicos do ambiente.

## 📁 Documentação

A pasta `04_DOCUMENTO` contém o artigo acadêmico e as evidências utilizadas para documentar o desenvolvimento, a modelagem e a execução do projeto.

## 👨‍💻 Projeto acadêmico

Desenvolvido como projeto acadêmico com foco em Engenharia de Dados, integração de dados, modelagem dimensional, ETL incremental e Business Intelligence.

**Repositório:** [INSERIR LINK DO GITHUB]
