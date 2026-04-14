from datetime import datetime
from airflow import DAG
from airflow.datasets import Dataset
from cosmos import DbtTaskGroup, ProjectConfig, ProfileConfig, ExecutionConfig
from cosmos.constants import ExecutionMode

# Watch all 4 datasets emitted by the upstream ETL DAGs
dataset1 = Dataset("dataset://sqlite/raw_table_1")
dataset2 = Dataset("dataset://sqlite/raw_table_2")
dataset3 = Dataset("dataset://sqlite/raw_table_3")
dataset4 = Dataset("dataset://sqlite/raw_table_4")

# Trigger on ANY of them using the OR (|) operator (Airflow 2.1+ dataset logic)
trigger_schedule = dataset1 | dataset2 | dataset3 | dataset4

DBT_PROJECT_PATH = "/opt/airflow/dbt_project"

profile_config = ProfileConfig(
    profile_name="default",
    target_name="dev",
    profiles_yml_filepath=f"{DBT_PROJECT_PATH}/profiles.yml"
)

project_config = ProjectConfig(DBT_PROJECT_PATH)

with DAG(
    dag_id="agg_dag_mart",
    start_date=datetime(2024, 1, 1),
    schedule=trigger_schedule,
    catchup=False,
    tags=["aggregation", "demo", "event-driven"]
) as dag:
    
    # Run the downstream mart model joining all 4 tables
    dbt_mart = DbtTaskGroup(
        group_id="dbt_mart_combined",
        project_config=project_config,
        profile_config=profile_config,
        execution_config=ExecutionConfig(execution_mode=ExecutionMode.LOCAL),
        operator_args={"select": "mart_combined"}
    )
