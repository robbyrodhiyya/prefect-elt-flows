from prefect import flow, task
from prefect.blocks.system import Secret
from pymongo import MongoClient
from supabase import create_client, Client

@task(retries=2, retry_delay_seconds=10)
def check_mongodb_stats(mongo_uri: str, db_name: str) -> dict:
    client = MongoClient(mongo_uri)
    db = client[db_name]
    
    stats = db.command("dbStats")
    storage_mb = round(stats.get("storageSize", 0) / (1024 * 1024), 2)
    total_docs = sum(
        db[col].estimated_document_count() 
        for col in db.list_collection_names()
    )
    
    client.close()
    return {
        "mongo_db_name": db_name,
        "total_documents": total_docs,
        "storage_size_mb": storage_mb,
        "status": "OK"
    }

@task(retries=2, retry_delay_seconds=10)
def log_to_supabase(supabase_url: str, supabase_key: str, metrics: dict):
    supabase: Client = create_client(supabase_url, supabase_key)
    response = supabase.table("db_health_checks").insert(metrics).execute()
    return response.data

@flow(name="db-health-check")
def health_check_flow():
    mongo_uri = Secret.load("mongo-uri").get()
    mongo_db_name = Secret.load("mongo-db-name").get()
    supabase_url = Secret.load("supabase-url").get()
    supabase_key = Secret.load("supabase-service-key").get()
    
    metrics = check_mongodb_stats(mongo_uri, mongo_db_name)
    log_to_supabase(supabase_url, supabase_key, metrics)

if __name__ == "__main__":
    health_check_flow.serve(
        name="stb-db-health-check",
        cron="0 9 */3 * *",  # Jam 09:00 WIB setiap 3 hari sekali
        limit=1              # Mencegah lonjakan RAM di STB
    )
