from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from datetime import datetime, timedelta

import yfinance as yf
import pandas as pd
import os

# Konfigurasi
# kode_ticker = "PTBA.JK"
kode_ticker = ["PTBA.JK", "ADRO.JK", "ITMG.JK", "INDY.JK", "HRUM.JK"] # List kode ticker saham yang ingin diambil datanya
file_path_dict = {} # Dictionary untuk menyimpan path file CSV yang dihasilkan dari setiap ticker

def get_ticker_data():
    while kode_ticker:
        kode_saham = yf.Ticker(kode_ticker[0])

        history_saham = kode_saham.history(period="5y", interval="1d") # Ambil data harian selama 5 tahun (5y)
        history_saham[["Open", "High", "Low", "Close", "Volume"]] = history_saham[["Open", "High", "Low", "Close", "Volume"]].round(0) # Pembulatan ke 0 desimal
        history_saham = history_saham.reset_index() # Mengubah kolom index (date) menjadi kolom biasa
        history_saham["Date"] = pd.to_datetime(history_saham["Date"]).dt.date # Format datetime menjadi date (YYYY-MM-DD)
        history_saham = history_saham[["Date", "Open", "High", "Low", "Close", "Volume"]] # Mengatur ulang kolom sesuai urutan yang diinginkan
        history_saham.insert(1, "Ticker", kode_ticker[0]) # Menambahkan kolom Ticker di kolom kedua
        target_dir = '/opt/airflow/data/tmp'
        
        # Cek apakah folder ada, kalau tidak ada, buat!
        if not os.path.exists(target_dir):
            os.makedirs(target_dir, exist_ok=True)
            print(f"Folder {target_dir} berhasil dibuat.")
        
        file_path = f"/opt/airflow/data/tmp/history_saham_{kode_ticker[0]}_{datetime.now().strftime('%Y%m%d')}.csv" # Tentukan path untuk menyimpan file CSV
        history_saham.to_csv(file_path, index=False) # Simpan dataframe ke file CSV
        print(f"Data berhasil disimpan ke {file_path}") # Log lokasi penyimpanan

        file_path_dict[kode_ticker[0]] = file_path # Simpan path file CSV ke dictionary file_path_dict
        kode_ticker.pop(0) # Hapus ticker yang sudah diproses dari list

    print(f"Semua data ticker berhasil diproses. Dictionary file CSV: {file_path_dict}") # Log dictionary file CSV yang dihasilkan
    return file_path_dict # Kembalikan dictionary path file CSV yang dihasilkan dari setiap ticker

def store_to_postgres(file_path_dict): 
    print(f"Memulai proses penyimpanan ke PostgreSQL. Dictionary file CSV yang akan diproses: {file_path_dict}") # Log dictionary file CSV yang akan diproses
    for ticker, file_path in file_path_dict.items():
        if file_path is not None: # Cek apakah file_path tidak kosong
            history_saham = pd.read_csv(file_path) # Baca file CSV ke dataframe
            pg_hook = PostgresHook(postgres_conn_id='postgres_default') # Memanggil koneksi postgres yang sudah dibuat di Airflow Connections
            engine = pg_hook.get_sqlalchemy_engine() # Mendapatkan SQLAlchemy engine dari PostgresHook
            table_name = f"history_saham_{ticker}" # Tentukan nama tabel di PostgreSQL berdasarkan ticker saham
            history_saham.to_sql(table_name, engine, if_exists='replace', index=False) # Simpan dataframe ke tabel di PostgreSQL, jika tabel sudah ada maka akan di-replace
            print(f"Berhasil simpan {file_path} sebanyak {len(history_saham)} baris ke tabel {table_name}.")
        else:
            raise ValueError("Dataframe kosong, periksa Task 1!")

def cleanup_csv(file_path_dict):
    for ticker, file_path in file_path_dict.items():
        if os.path.exists(file_path):
            os.remove(file_path) # Hapus file CSV setelah data berhasil disimpan ke database
            print(f"File {file_path} berhasil dihapus.")
        else:
            print(f"File {file_path} tidak ditemukan untuk dihapus.")
            file_path_dict.pop(ticker) # Hapus ticker dan path file CSV yang sudah diproses dari dictionary meskipun file tidak ditemukan

default_args = {
    'owner': 'airflow',
    'retries': 1,
    'retry_delay': timedelta(minutes=2),
}

with DAG(
    dag_id='history_saham_with_csv',
    default_args=default_args,
    description='Ambil data yfinance dan simpan ke postgres dengan CSV',
    schedule='0 8 * * *',  # Setiap hari pukul 08:00
    start_date=datetime(2023, 1, 1),
    catchup=False
) as dag:

    start_task = BashOperator(
        task_id='start_task',
        bash_command='echo "Starting DAG..."'
    )

    task_get_data = PythonOperator(
        task_id='get_data_saham',
        python_callable=get_ticker_data,
    )

    task_store_to_db = PythonOperator(
        task_id='store_to_db',
        python_callable=store_to_postgres,
        op_kwargs={'file_path_dict': task_get_data.output}, 
    )

    task_cleanup = PythonOperator(
        task_id='cleanup_csv',
        python_callable=cleanup_csv,
        op_kwargs={'file_path_dict': task_get_data.output},
    )

    finish_task = BashOperator(
        task_id='finish_task',
        bash_command='echo "DAG selesai!"'
    )

    start_task >> task_get_data >> task_store_to_db >> task_cleanup >> finish_task