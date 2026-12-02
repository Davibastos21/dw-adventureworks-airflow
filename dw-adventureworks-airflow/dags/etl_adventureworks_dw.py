from datetime import datetime, timedelta
import pandas as pd
from sqlalchemy import MetaData, Table
from sqlalchemy.dialects.postgresql import insert
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

default_args = {
    "owner": "unisales_dw",
    "depends_on_past": False,
    "start_date": datetime(2026, 1, 1),
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}


def _upsert_dataframe(df: pd.DataFrame, table_name: str, conflict_cols: list[str], update_cols: list[str], engine):
    if df.empty:
        return

    records = df.to_dict(orient="records")
    with engine.begin() as conn:
        metadata = MetaData(schema="dw")
        tbl = Table(table_name, metadata, autoload_with=engine)

        stmt = insert(tbl).values(records)
        if update_cols:
            set_mapping = {col: getattr(stmt.excluded, col) for col in update_cols}
            stmt = stmt.on_conflict_do_update(index_elements=conflict_cols, set_=set_mapping)
        else:
            stmt = stmt.on_conflict_do_nothing(index_elements=conflict_cols)

        conn.execute(stmt)


def etl_dimensoes():
    pg_hook = PostgresHook(postgres_conn_id="postgres_adventureworks")
    engine = pg_hook.get_sqlalchemy_engine()

    # 1. Dimensão Produto
    sql_prod = """
        SELECT
            p.productid AS id_produto_origem,
            p.productnumber AS numero_produto,
            p.name AS nome_produto,
            COALESCE(p.color, 'Não Informada') AS cor,
            COALESCE(ps.name, 'Sem Subcategoria') AS subcategoria,
            COALESCE(pc.name, 'Sem Categoria') AS categoria
        FROM production.product p
        LEFT JOIN production.productsubcategory ps
            ON p.productsubcategoryid = ps.productsubcategoryid
        LEFT JOIN production.productcategory pc
            ON ps.productcategoryid = pc.productcategoryid
    """
    df_prod = pd.read_sql(sql_prod, engine)
    _upsert_dataframe(
        df=df_prod,
        table_name="dim_produto",
        conflict_cols=["id_produto_origem"],
        update_cols=["numero_produto", "nome_produto", "cor", "subcategoria", "categoria"],
        engine=engine,
    )

    # 2. Dimensão Território
    sql_terr = """
        SELECT
            territoryid AS id_territorio_origem,
            name AS nome_territorio,
            countryregioncode AS codigo_pais,
            "group" AS grupo_continental
        FROM sales.salesterritory
    """
    df_terr = pd.read_sql(sql_terr, engine)
    _upsert_dataframe(
        df=df_terr,
        table_name="dim_territorio",
        conflict_cols=["id_territorio_origem"],
        update_cols=["nome_territorio", "codigo_pais", "grupo_continental"],
        engine=engine,
    )

    # 3. Dimensão Cliente
    sql_cli = """
        SELECT
            c.customerid AS id_cliente_origem,
            COALESCE(
                TRIM(CONCAT_WS(' ', p.firstname, p.middlename, p.lastname)),
                s.name,
                'Cliente Não Identificado'
            ) AS nome_completo,
            CASE
                WHEN c.personid IS NOT NULL THEN 'Individual'
                ELSE 'Loja'
            END AS tipo_cliente
        FROM sales.customer c
        LEFT JOIN person.person p
            ON c.personid = p.businessentityid
        LEFT JOIN sales.store s
            ON c.storeid = s.businessentityid
    """
    df_cli = pd.read_sql(sql_cli, engine)
    _upsert_dataframe(
        df=df_cli,
        table_name="dim_cliente",
        conflict_cols=["id_cliente_origem"],
        update_cols=["nome_completo", "tipo_cliente"],
        engine=engine,
    )


def etl_dim_tempo_e_fato():
    pg_hook = PostgresHook(postgres_conn_id="postgres_adventureworks")
    engine = pg_hook.get_sqlalchemy_engine()

    sql_vendas = """
        SELECT
            soh.salesorderid AS id_pedido_origem,
            sod.salesorderdetailid AS id_item_pedido_origem,
            soh.orderdate::date AS data_pedido,
            soh.customerid AS id_cliente_origem,
            COALESCE(soh.territoryid, 1) AS id_territorio_origem,
            soh.status AS status_pedido,
            CASE
                WHEN soh.onlineorderflag THEN 'Online'
                ELSE 'Loja Física'
            END AS canal_venda,
            sod.productid AS id_produto_origem,
            sod.orderqty AS quantidade_vendida,
            sod.unitprice AS preco_unitario,
            ROUND((sod.unitprice * sod.unitpricediscount * sod.orderqty)::numeric, 2) AS valor_desconto,
            sod.linetotal AS valor_total_liquido
        FROM sales.salesorderheader soh
        JOIN sales.salesorderdetail sod
            ON soh.salesorderid = sod.salesorderid
    """
    df_vendas = pd.read_sql(sql_vendas, engine)
    if df_vendas.empty:
        return

    # 1. Dimensão Tempo
    datas = pd.DatetimeIndex(pd.to_datetime(df_vendas["data_pedido"].unique()))
    df_tempo = pd.DataFrame({
        "sk_tempo": datas.strftime("%Y%m%d").astype(int),
        "data_completa": datas.date,
        "ano": datas.year.astype(int),
        "trimestre": datas.quarter.astype(int),
        "mes": datas.month.astype(int),
        "nome_mes": datas.strftime("%B"),
        "dia": datas.day.astype(int),
        "dia_semana": datas.strftime("%A"),
    })
    _upsert_dataframe(
        df=df_tempo,
        table_name="dim_tempo",
        conflict_cols=["sk_tempo"],
        update_cols=[],
        engine=engine,
    )

    # 2. Lookup das Surrogate Keys
    dim_prod = pd.read_sql("SELECT sk_produto, id_produto_origem FROM dw.dim_produto", engine)
    dim_cli = pd.read_sql("SELECT sk_cliente, id_cliente_origem FROM dw.dim_cliente", engine)
    dim_terr = pd.read_sql("SELECT sk_territorio, id_territorio_origem FROM dw.dim_territorio", engine)

    df_vendas["sk_tempo"] = pd.to_datetime(df_vendas["data_pedido"]).dt.strftime("%Y%m%d").astype(int)

    df_fato = (
        df_vendas.merge(dim_prod, on="id_produto_origem", how="inner")
        .merge(dim_cli, on="id_cliente_origem", how="inner")
        .merge(dim_terr, on="id_territorio_origem", how="inner")
    )

    colunas_fato = [
        "sk_tempo",
        "sk_produto",
        "sk_cliente",
        "sk_territorio",
        "id_pedido_origem",
        "id_item_pedido_origem",
        "canal_venda",
        "status_pedido",
        "quantidade_vendida",
        "preco_unitario",
        "valor_desconto",
        "valor_total_liquido",
    ]
    df_fato_final = df_fato[colunas_fato].drop_duplicates(
        subset=["id_pedido_origem", "id_item_pedido_origem"]
    )

    _upsert_dataframe(
        df=df_fato_final,
        table_name="fato_vendas",
        conflict_cols=["id_pedido_origem", "id_item_pedido_origem"],
        update_cols=[
            "sk_tempo",
            "sk_produto",
            "sk_cliente",
            "sk_territorio",
            "canal_venda",
            "status_pedido",
            "quantidade_vendida",
            "preco_unitario",
            "valor_desconto",
            "valor_total_liquido",
        ],
        engine=engine,
    )


with DAG(
    dag_id="etl_adventureworks_dw",
    default_args=default_args,
    description="Pipeline ETL idempotente da base AdventureWorks para o Data Warehouse em PostgreSQL",
    schedule="@daily",
    catchup=False,
    tags=["unisales", "dw", "adventureworks", "etl"],
) as dag:
    t1_carregar_dimensoes = PythonOperator(
        task_id="carregar_dimensoes",
        python_callable=etl_dimensoes,
    )

    t2_carregar_tempo_e_fato = PythonOperator(
        task_id="carregar_tempo_e_fato",
        python_callable=etl_dim_tempo_e_fato,
    )

    t1_carregar_dimensoes >> t2_carregar_tempo_e_fato