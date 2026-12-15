from prefect import serve
from prefect.schedules import Cron
from flows.health_check import health_check_flow

if __name__ == "__main__":
    health_check_deploy = health_check_flow.to_deployment(
        name="stb-db-health-check",
        schedule=Cron("0 9 */3 * *", timezone="Asia/Jakarta")
    )

    serve(
        health_check_deploy,
        limit=1
    )
