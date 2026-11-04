from airflow.hooks.base import BaseHook

import pyodbc
import psycopg2


def conectar_sql_server():
    conn = BaseHook.get_connection("sqlserver_origem")

    conexao = pyodbc.connect(
        "DRIVER={ODBC Driver 18 for SQL Server};"
        f"SERVER={conn.host},{conn.port or 1433};"
        f"DATABASE={conn.schema};"
        f"UID={conn.login};"
        f"PWD={conn.password};"
        "Encrypt=yes;"
        "TrustServerCertificate=yes;"
        "Connection Timeout=15;"
    )

    return conexao


def conectar_postgres():
    conn = BaseHook.get_connection("postgres_dw")

    conexao = psycopg2.connect(
        host=conn.host,
        port=conn.port or 5432,
        database=conn.schema,
        user=conn.login,
        password=conn.password,
    )

    return conexao