from datetime import datetime
from pathlib import Path
from cosmos import DbtTaskGroup, ProjectConfig, ProfileConfig, ExecutionConfig
from cosmos.profiles.trino import TrinoBaseProfileMapping
from cosmos.operators import DbtDocsOperator
from airflow.decorators import dag

DBT_ROOT_PATH = Path("/opt/airflow/dbt/streaming_pipeline")

profile_config = ProfileConfig(
    profile_name="streaming_pipeline",
    target_name="dev",
    profile_mapping=TrinoBaseProfileMapping(
        conn_id="trino_conn",
        profile_args={
            "database": "iceberg",
            "schema": "gold"
        },
    ),
)

project_config = ProjectConfig(DBT_ROOT_PATH)

execution_config = ExecutionConfig(
    dbt_executable_path="/home/airflow/.local/bin/dbt",
)

@dag(
    dag_id="medallion_pipeline_dag",
    schedule=None,
    start_date=datetime(2026, 5, 1),
    max_active_tasks=1,
    catchup=False,
    default_args={"retries": 2},
    tags=["lakehouse", "dbt", "gold"]
)
def medallion_pipeline():

    dbt_gold = DbtTaskGroup(
        group_id="dbt_gold",
        project_config=project_config,
        profile_config=profile_config,
        execution_config=execution_config,
        operator_args={"install_deps": True},
    )

    generate_docs = DbtDocsOperator(
        task_id="generate_dbt_docs",
        project_dir=str(DBT_ROOT_PATH),
        profile_config=profile_config,
        execution_config=execution_config,
        dbt_cmd_flags=["--target-path", f"{DBT_ROOT_PATH}/target"],
    )

    dbt_gold >> generate_docs

medallion_pipeline()