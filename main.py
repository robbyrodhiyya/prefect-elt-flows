from prefect import serve
from prefect.schedules import Cron
from flows.health_check import health_check_flow
from flows.update_mongo_ip import update_mongo_ip

if __name__ == "__main__":
    health_check_deploy = health_check_flow.to_deployment(
        name="stb-db-health-check",
        schedule=Cron("0 9 */3 * *", timezone="Asia/Jakarta")
    )

    update_mongo_ip_deploy = update_mongo_ip.to_deployment(
        name="stb-update-mongo-ip",
        schedule=Cron("0 6 * * *", timezone="Asia/Jakarta")
    )

    serve(
        health_check_deploy,
        update_mongo_ip_deploy,
        limit=1
    )
