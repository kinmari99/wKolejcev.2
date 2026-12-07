
from prefect.schedules import Cron
from run_all_pipelines_local import master_nfz_pipeline


if __name__ == "__main__":

    master_nfz_pipeline.serve(
        name="nfz-monthly-refresh",
        schedules=[
            Cron(
                "0 6 20 * *",
                timezone="Europe/Warsaw"
            )
        ],
        pause_on_shutdown=False,
        limit=1
    )
