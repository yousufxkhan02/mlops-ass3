from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta
import requests
import pandas as pd
import psycopg2
import os

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Initialize DAG
dag = DAG(
    'nasa_apod_etl_pipeline',
    default_args=default_args,
    description='ETL pipeline for NASA APOD data',
    schedule_interval='@daily',
    catchup=False,
)

# Step 1: Extract data from NASA API
def extract_apod_data(**kwargs):
    url = "https://api.nasa.gov/planetary/apod?api_key=DEMO_KEY"
    response = requests.get(url)
    data = response.json()
    
    # Push data to XCom for next task
    kwargs['ti'].xcom_push(key='apod_data', value=data)
    print(f"Extracted data for date: {data.get('date')}")

extract_task = PythonOperator(
    task_id='extract_data',
    python_callable=extract_apod_data,
    provide_context=True,
    dag=dag,
)

# Step 2: Transform data
def transform_apod_data(**kwargs):
    ti = kwargs['ti']
    data = ti.xcom_pull(key='apod_data', task_ids='extract_data')
    
    # Select specific fields
    transformed_data = {
        'date': data.get('date'),
        'title': data.get('title'),
        'url': data.get('url'),
        'explanation': data.get('explanation'),
        'media_type': data.get('media_type')
    }
    
    # Convert to DataFrame
    df = pd.DataFrame([transformed_data])
    
    # Push transformed data
    ti.xcom_push(key='transformed_data', value=df.to_dict('records')[0])
    print(f"Transformed data: {transformed_data['title']}")

transform_task = PythonOperator(
    task_id='transform_data',
    python_callable=transform_apod_data,
    provide_context=True,
    dag=dag,
)

# Step 3: Load data to PostgreSQL and CSV
def load_data(**kwargs):
    ti = kwargs['ti']
    data = ti.xcom_pull(key='transformed_data', task_ids='transform_data')
    
    # Create DataFrame
    df = pd.DataFrame([data])
    
    # Load to CSV
    csv_path = '/usr/local/airflow/data/apod_data.csv'
    os.makedirs(os.path.dirname(csv_path), exist_ok=True)
    
    # Append to CSV if exists, otherwise create new
    if os.path.exists(csv_path):
        df.to_csv(csv_path, mode='a', header=False, index=False)
    else:
        df.to_csv(csv_path, mode='w', header=True, index=False)
    
    print(f"Data saved to CSV: {csv_path}")
    
    # Load to PostgreSQL
    try:
        conn = psycopg2.connect(
            host=os.getenv('POSTGRES_HOST', 'postgres'),
            database=os.getenv('POSTGRES_DB', 'airflow'),
            user=os.getenv('POSTGRES_USER', 'airflow'),
            password=os.getenv('POSTGRES_PASSWORD', 'airflow')
        )
        cursor = conn.cursor()
        
        # Create table if not exists
        create_table_query = """
        CREATE TABLE IF NOT EXISTS apod_data (
            date DATE PRIMARY KEY,
            title TEXT,
            url TEXT,
            explanation TEXT,
            media_type TEXT
        );
        """
        cursor.execute(create_table_query)
        
        # Insert data
        insert_query = """
        INSERT INTO apod_data (date, title, url, explanation, media_type)
        VALUES (%s, %s, %s, %s, %s)
        ON CONFLICT (date) DO UPDATE
        SET title = EXCLUDED.title,
            url = EXCLUDED.url,
            explanation = EXCLUDED.explanation,
            media_type = EXCLUDED.media_type;
        """
        cursor.execute(insert_query, (
            data['date'],
            data['title'],
            data['url'],
            data['explanation'],
            data['media_type']
        ))
        
        conn.commit()
        cursor.close()
        conn.close()
        print("Data loaded to PostgreSQL")
        
    except Exception as e:
        print(f"Error loading to PostgreSQL: {e}")
        raise

load_task = PythonOperator(
    task_id='load_data',
    python_callable=load_data,
    provide_context=True,
    dag=dag,
)

# Step 4: Version data with DVC
dvc_add_task = BashOperator(
    task_id='dvc_add',
    bash_command='''
    cd /usr/local/airflow/data && \
    
    # Initialize git if not exists
    if [ ! -d ".git" ]; then
        git init
        git config user.email "airflow@example.com"
        git config user.name "Airflow"
    fi
    
    # Initialize DVC if not exists
    if [ ! -d ".dvc" ]; then
        dvc init
        git add .dvc .dvcignore
        git commit -m "Initialize DVC" || true
    fi
    
    # Add file to DVC
    dvc add apod_data.csv && \
    echo "DVC add successful" || echo "DVC add failed or no changes"
    ''',
    dag=dag,
)

# Step 5: Commit DVC metadata to Git
git_commit_task = BashOperator(
    task_id='git_commit',
    bash_command='''
    cd /usr/local/airflow/data && \
    git add apod_data.csv.dvc .gitignore && \
    git commit -m "Update APOD data version $(date +%Y-%m-%d)" || echo "No changes to commit"
    ''',
    dag=dag,
)
# Define task dependencies
extract_task >> transform_task >> load_task >> dvc_add_task >> git_commit_task