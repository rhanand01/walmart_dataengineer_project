from databricks.sdk.service.jobs import RunLifeCycleState , RunResultState
from databricks.sdk import WorkspaceClient
from time import sleep


def trigger_databricks_job():
    """
    Trigger a Databricks job and wait for its completion.
    """
    ws = WorkspaceClient(
        host = "Host URL",
        token = "db-token"
    )

    trigger_jobs = ws.jobs.run_now(job_id=100733150726029)

    while True:

        job_status = ws.jobs.get_run(trigger_jobs.run_id)

        state = job_status.state
        if state is None:
            raise RuntimeError("Job status did not include state information.")

        print(f"Current job state: {state.life_cycle_state}, Result state: {state.result_state}") 
        
        if state.life_cycle_state in [RunLifeCycleState.TERMINATED, RunLifeCycleState.SKIPPED, RunLifeCycleState.INTERNAL_ERROR]: 
            if state.result_state == RunResultState.SUCCESS: 
                print(" Job completed successfully.")
                break
            else:
                raise Exception(f"Job failed with state: {state.result_state}") 

        sleep(5)  # Wait for 5 seconds before checking the status again
    return "Databricks job completed successfully."


# if __name__ == "__main__":
#     print(trigger_databricks_job())