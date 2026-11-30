from airflow.sdk import dag, task

default_args = {
    "owner": "airflow"
}

@dag(
    dag_id="automation-task",
    default_args=default_args,
    catchup=False,
    tags=["athlete_avg"],
    schedule=None,
    max_active_runs=1
)
def athlete_avg_task():
    @task
    def build_bronze():
        from landing_to_bronze import landing_to_bronze

        landing_to_bronze()

    @task
    def build_silver():
        from bronze_to_silver import bronze_to_silver

        bronze_to_silver()

    @task
    def build_gold():
        from silver_to_gold import silver_to_gold

        silver_to_gold()

    build_bronze() >> build_silver() >> build_gold()


athlete_avg_task()
