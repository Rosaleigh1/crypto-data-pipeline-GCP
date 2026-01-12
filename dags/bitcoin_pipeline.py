from airflow.decorators import dag, task
from airflow.providers.google.cloud.transfers.local_to_gcs import LocalFilesystemToGCSOperator
from airflow.utils.dates import days_ago
import requests
import json
import os

# configurations
BUCKET_NAME = "my-crypto-learning-bucket-2026" 
GCS_PATH = "raw/bitcoin/"  # cloud storage path
LOCAL_FILE_PATH = "/tmp/bitcoin_price.json" # local temp file path

# DAG default arguments
default_args = {
    'owner': 'me',
}

@dag(
    dag_id='01_fetch_bitcoin_price', # DAG name
    default_args=default_args,
    schedule_interval='@daily', # schedule setting
    start_date=days_ago(1),
    catchup=False, # stop backfill
    tags=['crypto', 'beginner'],
)
def crypto_pipeline():

    # Task 1: extract data from CoinGecko API
    @task()
    def extract_bitcoin_data():
        # URL  CoinGecko API for Bitcoin price in USD
        url = "https://api.coingecko.com/api/v3/simple/price?ids=bitcoin&vs_currencies=usd&include_last_updated_at=true"
        
        print(f"Fetching data from {url}...")
        response = requests.get(url)
        data = response.json()
        
        # Save data to local file
        with open(LOCAL_FILE_PATH, 'w') as f:
            json.dump(data, f)
        
        print(f"Saved data to {LOCAL_FILE_PATH}")

    # Task 2: send file to GCS (Google Cloud Storage)
    upload_to_gcs = LocalFilesystemToGCSOperator(
        task_id='upload_to_gcs',
        src=LOCAL_FILE_PATH,         # local file path
        dst=GCS_PATH + "price_{{ ds }}.json", # cloud storage path (with date)
        bucket=BUCKET_NAME,
        gcp_conn_id='google_cloud_default', # name of the connection we set up
    )

    # Task dependencies
    extract_bitcoin_data() >> upload_to_gcs

# DAG execution
crypto_pipeline()