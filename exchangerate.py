from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.utils.email import send_email as airflow_send_email
from datetime import datetime
import requests
import pandas as pd

def send_email(success=True, error_msg=""):
    if success:
        subject = "Exchange Rates - Success"
        body = "Exchange rates data updated successfully"
    else:
        subject = "Exchange Rates - Failed"
        body = f"Failed to update exchange rates: \n ({error_msg})"
    
    airflow_send_email(
        to="**********@gmail.com",
        subject=subject,
        html_content=f"<p>{body}</p>"
    )

def get_exchange_rates():      
    url = "https://api.exchangerate.host/latest"
    parameters = {
        "access_key": "*************",
        "source": "USD"
    }
    
    response = requests.get(url, params=parameters, timeout=10)
    
    data = response.json()
    
    rates = data["rates"]
    df = pd.DataFrame(rates.items(), columns=["Target_Currency", "Exchange_Rate"])
    df.insert(0, "Base_Currency", data["base"])
    
    df.to_csv("/tmp/exchange_rates.csv", index=False)
        
def save_to_postgres():
    try:
        df = pd.read_csv("/tmp/exchange_rates.csv")
        hook = PostgresHook(postgres_conn_id='postgres_churn')
        conn = hook.get_conn()
        cursor = conn.cursor()
        
        # current exchange rates
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS exchange_rates_current (
                id SERIAL PRIMARY KEY,
                base_currency VARCHAR(10),
                target_currency VARCHAR(10),
                exchange_rate DECIMAL(20, 8),
                last_updated TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                UNIQUE(base_currency, target_currency)
            )
        """)
        
        #history of exchange rates
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS exchange_rates_historical (
                id SERIAL PRIMARY KEY,
                base_currency VARCHAR(10),
                target_currency VARCHAR(10),
                exchange_rate DECIMAL(20, 8),
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)

        # Insert to history table
        for index, row in df.iterrows():
            cursor.execute("""
                INSERT INTO exchange_rates_historical (base_currency, target_currency, exchange_rate)
                VALUES (%s, %s, %s)
            """, (row['Base_Currency'], row['Target_Currency'], row['Exchange_Rate']))

        # Insert to current table
        for index, row in df.iterrows():
            cursor.execute("""
                INSERT INTO exchange_rates_current (base_currency, target_currency, exchange_rate)
                VALUES (%s, %s, %s)
                ON CONFLICT (base_currency, target_currency) 
                DO UPDATE SET 
                    exchange_rate = EXCLUDED.exchange_rate,
                    last_updated = CURRENT_TIMESTAMP
            """, (row['Base_Currency'], row['Target_Currency'], row['Exchange_Rate']))
                
        conn.commit()
        cursor.close()
        conn.close()
        
        
        send_email(success=True)  
    except Exception as e:
        send_email(success=False, error_msg=str(e))
        raise

with DAG(
    'simple_exchange_rates',
    start_date=datetime(2025, 11, 7),
    schedule_interval='@daily',
    catchup=False,
    tags=['exchange_rates']
) as dag:

    get_data = PythonOperator(
        task_id='get_exchange_rates',
        python_callable=get_exchange_rates
    )

    save_data = PythonOperator(
        task_id='save_to_postgres',
        python_callable=save_to_postgres
    )

    get_data >> save_data
