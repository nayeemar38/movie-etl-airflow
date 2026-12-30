from datetime import datetime

from airflow.decorators import dag
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator


@dag(
    dag_id="user_processing",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    tags=["user-processing"],
)
def user_processing_dag():

    create_table = SQLExecuteQueryOperator(
        task_id="create_table",
        conn_id="postgres",
        sql="""
            CREATE TABLE IF NOT EXISTS users (
                id INT PRIMARY KEY,
                first_name VARCHAR(50),
                last_name VARCHAR(50),
                email VARCHAR(255),
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
        """
    )

    insert_user_data = SQLExecuteQueryOperator(
        task_id="insert_user_data",
        conn_id="postgres",
        sql="""
            INSERT INTO users (id, first_name, last_name, email)
            VALUES
                (1, 'John', 'Doe', 'john.doe@example.com'),
                (2, 'Jane', 'Smith', 'jane.smith@example.com'),
                (3, 'Michael', 'Brown', 'michael.brown@example.com');
        """
    )

    create_table >> insert_user_data


user_processing_dag()