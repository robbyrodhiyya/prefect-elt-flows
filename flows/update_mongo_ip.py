import ipaddress
from datetime import datetime, timedelta, timezone
from pathlib import Path
from prefect import flow, get_run_logger, task
from prefect.blocks.system import Secret
import requests
from requests.auth import HTTPDigestAuth

BASE_DIR = Path(__file__).resolve().parent.parent
LAST_IP_FILE = BASE_DIR / "last_ip.txt"


@task(retries=2, retry_delay_seconds=10)
def get_public_ip() -> str:
    logger = get_run_logger()
    providers = ["https://api.ipify.org", "https://ifconfig.me/ip"]

    for url in providers:
        try:
            resp = requests.get(url, timeout=10)
            resp.raise_for_status()
            ip_str = resp.text.strip()
            ipaddress.ip_address(ip_str)
            return ip_str
        except Exception as e:
            logger.warning(f"Gagal mengambil IP dari {url}: {e}")

    raise RuntimeError("Semua provider gagal mengembalikan IP publik yang valid.")


@task
def sync_mongo_access_list(
    current_ip: str, public_key: str, private_key: str, group_id: str
):
    logger = get_run_logger()
    auth = HTTPDigestAuth(public_key, private_key)
    base_host = "cloud.mongodb.com"
    api_path = f"/api/atlas/v2/groups/{group_id}/accessList"
    api_url = f"https://{base_host}{api_path}"
    headers = {
        "Accept": "application/vnd.atlas.2025-03-12+json",
        "Content-Type": "application/json",
    }

    last_ip = LAST_IP_FILE.read_text().strip() if LAST_IP_FILE.exists() else ""

    if current_ip == last_ip:
        logger.info(f"IP tidak berubah: {current_ip}")
        return

    logger.info(f"IP berubah: {last_ip or 'Kosong'} -> {current_ip}")

    # 1. Hapus IP lama
    if last_ip:
        logger.info(f"Menghapus IP lama: {last_ip}")
        del_resp = requests.delete(
            f"{api_url}/{last_ip}", auth=auth, headers=headers, timeout=15
        )
        if del_resp.status_code not in (200, 202, 204, 404):
            logger.warning(
                f"Respons hapus IP lama ({del_resp.status_code}): {del_resp.text}"
            )

    # 2. Tambah IP baru dengan masa berlaku +3 hari
    expire_date = (datetime.now(timezone.utc) + timedelta(days=3)).strftime(
        "%Y-%m-%dT%H:%M:%SZ"
    )
    payload = [
        {
            "ipAddress": current_ip,
            "comment": "Auto-updated from Armbian server",
            "deleteAfterDate": expire_date,
        }
    ]

    logger.info(f"Menambahkan IP baru: {current_ip} (expire: {expire_date})")
    post_resp = requests.post(
        api_url, auth=auth, headers=headers, json=payload, timeout=15
    )
    post_resp.raise_for_status()

    logger.info(f"Sukses update MongoDB Atlas: {post_resp.json()}")
    LAST_IP_FILE.write_text(current_ip)


@flow(name="update-mongo-ip", log_prints=True)
def update_mongo_ip():
    public_key = Secret.load("mongo-public-key").get()
    private_key = Secret.load("mongo-private-key").get()
    group_id = Secret.load("mongo-group-id").get()

    current_ip = get_public_ip()
    sync_mongo_access_list(current_ip, public_key, private_key, group_id)
