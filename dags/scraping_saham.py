from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from datetime import datetime, timedelta

import yfinance as yf
import pandas as pd

# Konfigurasi
kode_ticker = "PTBA.JK"
table_name = "history_saham_"+kode_ticker

def get_ticker_data():
    kode_saham = yf.Ticker(kode_ticker)

    history_saham = kode_saham.history(period="5y", interval="1d") # Ambil data harian selama 5 tahun (5y)
    history_saham[["Open", "High", "Low", "Close", "Volume"]] = history_saham[["Open", "High", "Low", "Close", "Volume"]].round(0) # Pembulatan ke 0 desimal
    history_saham = history_saham.reset_index() # Mengubah kolom index (date) menjadi kolom biasa
    history_saham["Date"] = pd.to_datetime(history_saham["Date"]).dt.date # Format datetime menjadi date (YYYY-MM-DD)
    history_saham = history_saham[["Date", "Open", "High", "Low", "Close", "Volume"]] # Mengatur ulang kolom sesuai urutan yang diinginkan
    history_saham.insert(1, "Ticker", kode_ticker) # Menambahkan kolom Ticker di kolom kedua

    return history_saham
    
def store_to_postgres(history_saham): 
    if history_saham is not None and not history_saham.empty: # Cek apakah dataframe tidak kosong
        pg_hook = PostgresHook(postgres_conn_id='postgres_default') # Memanggil koneksi postgres yang sudah dibuat di Airflow Connections
        engine = pg_hook.get_sqlalchemy_engine() # Mendapatkan SQLAlchemy engine dari PostgresHook
        history_saham.to_sql(table_name, engine, if_exists='replace', index=False) # Simpan dataframe ke tabel di PostgreSQL, jika tabel sudah ada maka akan di-replace
        print(f"Berhasil simpan {len(history_saham)} baris.") 
    else:
        raise ValueError("Dataframe kosong, periksa Task 1!")

default_args = {
    'owner': 'airflow',
    'retries': 1,
    'retry_delay': timedelta(minutes=2),
}

with DAG(
    dag_id='scraping_history_saham',
    default_args=default_args,
    description='Ambil data yfinance dan simpan ke postgres',
    schedule='0 8 * * *',  # Setiap hari pukul 08:00
    start_date=datetime(2023, 1, 1),
    catchup=False
) as dag:

    task_get_data = PythonOperator(
        task_id='get_data_saham',
        python_callable=get_ticker_data,
    )

    task_store_to_db = PythonOperator(
        task_id='store_to_db',
        python_callable=store_to_postgres,
        op_kwargs={'history_saham': task_get_data.output}, 
    )

    task_get_data >> task_store_to_db