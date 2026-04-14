import os
import pandas as pd
import sqlite3
from datetime import datetime
from airflow import DAG
from airflow.datasets import Dataset
from airflow.decorators import task
from cosmos import DbtTaskGroup, ProjectConfig, ProfileConfig, ExecutionConfig
from cosmos.constants import ExecutionMode

DBT_PROJECT_PATH = "/opt/airflow/dbt_project"

# Use the generated profiles.yml
profile_config = ProfileConfig(
    profile_name="default",
    target_name="dev",
    profiles_yml_filepath=f"{DBT_PROJECT_PATH}/profiles.yml"
)

project_config = ProjectConfig(DBT_PROJECT_PATH)

def create_etl_dag(dag_id, table_num):
    # Emit dataset upon successful completion of the DAG's task
    dataset = Dataset(f"dataset://sqlite/raw_table_{table_num}")
    
    with DAG(
        dag_id=dag_id,
        start_date=datetime(2024, 1, 1),
        schedule_interval=None,  # Manual trigger to start the cascade
        catchup=False,
        default_args={"retries": 1},
        tags=["etl", "demo"]
    ) as dag:
        
        @task(outlets=[dataset])  # We emit the dataset here!
        def load_csv_to_sqlite():
            csv_path = f"/opt/airflow/data/data_{table_num}.csv"
            db_path = "/opt/airflow/db/demo.db"
            df = pd.read_csv(csv_path)
            # SQLite connection
            conn = sqlite3.connect(db_path)
            table_name = f"raw_table_{table_num}"
            df.to_sql(table_name, conn, if_exists="replace", index=False)
            conn.close()
            print(f"Loaded {len(df)} rows into {table_name}")

        load_task = load_csv_to_sqlite()

        # Cosmos dbt task group
        dbt_task = DbtTaskGroup(
            group_id=f"dbt_stg_table_{table_num}",
            project_config=project_config,
            profile_config=profile_config,
            execution_config=ExecutionConfig(execution_mode=ExecutionMode.LOCAL),
            # Filter to run only the model related to this DAG
            operator_args={"select": f"stg_table_{table_num}"}
        )

        load_task >> dbt_task

    return dag

# Generate DAGs 1 to 4 dynamically
for i in range(1, 5):
    dag_id = f"etl_dag_{i}"
    globals()[dag_id] = create_etl_dag(dag_id, i)
