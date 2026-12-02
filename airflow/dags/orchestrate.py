from airflow.sdk import dag, task
from airflow.providers.standard.operators.bash import BashOperator
import pendulum
import utils  # Import the utils module to use the WorkspaceClient and job triggering functions

@dag(
        dag_id="orchestrate_dag",
        schedule="0 11 * * *", # Run the DAG every day at 11:00 AM
        start_date=pendulum.datetime(year=2027, month=1, day=1, tz="UTC"),
        catchup=False,

)
def orchestrate():

    @task
    def ingest_cdc():
        return utils.trigger_databricks_job()  # Call the function from utils.py to trigger the Databricks job

    @task.bash
    def clean_target():
        return "rm -rf /opt/airflow/walmart_project/target && rm -rf /opt/airflow/walmart_project/logs"

    @task.bash  
    def source_freshness():
        # mannually set the working directory to the dbt project directory 
        return "cd /opt/airflow/walmart_project && dbt source freshness"
    
    # Silver Tech task to run dbt models in the silver_tech directory
    silver_tech = BashOperator(
        task_id='silver_tech',
        cwd='/opt/airflow/walmart_project',
        bash_command='dbt run --select silver_tech'
    )

    silver_tech_tests = BashOperator(
        task_id='silver_tech_tests',
        cwd='/opt/airflow/walmart_project',
        bash_command='dbt test --select silver_tech'
    )

    silver_business = BashOperator(
        task_id='silver_business',
        cwd='/opt/airflow/walmart_project',
        bash_command='dbt run --select silver_b'
    )

    silver_business_tests = BashOperator(
        task_id='silver_business_tests',
        cwd='/opt/airflow/walmart_project',
        bash_command='dbt test --select silver_b'
    )

    gold_ephemeral = BashOperator(
        task_id='gold_ephemeral',
        cwd='/opt/airflow/walmart_project',
        bash_command='dbt run --select gold/ephemeral'
    )

    gold_dimensions = BashOperator(
        task_id='gold_dimensions',
        cwd='/opt/airflow/walmart_project',
        bash_command='dbt snapshot'
    )
    gold_facts = BashOperator(
        task_id='gold_facts',
        cwd='/opt/airflow/walmart_project',
        bash_command='dbt run --select gold/fact'
    )

    ingest_cdc() >> clean_target() >> source_freshness() >> silver_tech >> silver_tech_tests >> silver_business >> silver_business_tests >> gold_ephemeral >> gold_dimensions >> gold_facts  # type: ignore

orchestrate_dag = orchestrate()
