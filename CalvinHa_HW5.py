# Homework 5 - porting HW4 to Airflow

from datetime import datetime, timedelta
import requests
from airflow import DAG
from airflow.decorators import task
from airflow.models import Variable
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook 

default_args = {
    "owner": "calvin",
    "retries": 0,
    "depends_on_past": False
}

def return_snowflake_conn():
    hook = SnowflakeHook(snowflake_conn_id='snowflake_conn')
    conn = hook.get_conn()
    return conn.cursor()

@task
def return_last_90d_price(symbol: str):
    vantage_api_key = Variable.get('alpha_vantage_api_key')
    url = f'https://www.alphavantage.co/query?function=TIME_SERIES_DAILY&symbol={symbol}&apikey={vantage_api_key}'
    r = requests.get(url)
    data = r.json()
    results = []
    for d in data["Time Series (Daily)"]:
        stock_info = data["Time Series (Daily)"][d]
        stock_info["date"] = d
        results.append(stock_info)
    return results[:90]

@task
def stock_info_pipeline(symbol: str, records: list):
    con = return_snowflake_conn()
    table = "RAW.stock_info"
    create_stock_table = """
    CREATE TABLE IF NOT EXISTS RAW.stock_info (
        symbol VARCHAR(10),
        date   DATE,
        open   FLOAT,
        high   FLOAT,
        low    FLOAT,
        close  FLOAT,
        volume INT,
        PRIMARY KEY (symbol, date)
    )
    """
    # SQL Transaction
    try:
        con.execute("BEGIN;")
        con.execute(create_stock_table)
        con.execute(f"DELETE FROM {table}")
        row_count = 0
        for r in records:  
            d      = r["date"]
            open   = r["1. open"]
            high   = r["2. high"]
            low    = r["3. low"]
            close  = r["4. close"]
            volume = r["5. volume"]
            con.execute(f"""
              INSERT INTO {table} (symbol, date, open, high, low, close, volume)
              VALUES ('{symbol}', '{d}', {open}, {high}, {low}, {close}, {volume})
            """)
            row_count += 1
        con.execute("COMMIT;")
    except Exception as e:
        con.execute("ROLLBACK;")
        print(f"Transaction failed. Error: {e}")
        raise

with DAG(
    dag_id="HW5_snowflake_stock_pipeline",
    description="Port HW4 stock pipeline into Airflow",
    start_date=datetime(2025, 10, 1),
    schedule_interval=None,      
    catchup=False,
    default_args=default_args,
    tags=["HW5", "stocks"],
) as dag:
    symbol = "EA"
    records = return_last_90d_price(symbol)
    load_stock_info = stock_info_pipeline(symbol, records)
    # Set task dependency
    records >> load_stock_info
    