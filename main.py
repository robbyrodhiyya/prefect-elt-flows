from typing import Literal
from prefect import flow, serve
from prefect.schedules import Cron
from flows.health_check import health_check_flow
from flows.update_mongo_ip import update_mongo_ip


@flow(name="stb-daily-pipeline", log_prints=True)
def daily_pipeline(target: Literal["update-mongo-ip", "db-health", "all"] = "update-mongo-ip"):
    if target in ("update-mongo-ip", "all"):
        update_mongo_ip()
    if target in ("db-health", "all"):
        health_check_flow()


if __name__ == "__main__":
    daily_deploy = daily_pipeline.to_deployment(
        name="stb-main-daily",
        schedules=[
            Cron(
                "0 6 * * *",
                timezone="Asia/Jakarta",
                parameters={"target": "update-mongo-ip"},
            ),
            Cron(
                "0 9 */3 * *",
                timezone="Asia/Jakarta",
                parameters={"target": "db-health"},
            ),
        ],
    )

    serve(daily_deploy, limit=1)
