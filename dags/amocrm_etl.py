import json
import os
from datetime import datetime

import psycopg2
import requests
from airflow import DAG
from airflow.operators.python import PythonOperator

# Yuklanadigan jadvallar ro'yxati. Yangi jadval qo'shish uchun
# shu yerga, USTUNLAR ga va JADVAL_SQL ga qo'shing.
JADVALLAR = ["leads", "contacts", "companies"]

USTUNLAR = {
    "leads": ["id", "name", "price", "status_id", "pipeline_id", "created_at", "updated_at"],
    "contacts": ["id", "name", "first_name", "last_name", "created_at", "updated_at"],
    "companies": ["id", "name", "created_at", "updated_at"],
}

JADVAL_SQL = {
    "leads": """CREATE TABLE IF NOT EXISTS leads (
        id BIGINT PRIMARY KEY, name TEXT, price BIGINT, status_id BIGINT,
        pipeline_id BIGINT, created_at BIGINT, updated_at BIGINT)""",
    "contacts": """CREATE TABLE IF NOT EXISTS contacts (
        id BIGINT PRIMARY KEY, name TEXT, first_name TEXT, last_name TEXT,
        created_at BIGINT, updated_at BIGINT)""",
    "companies": """CREATE TABLE IF NOT EXISTS companies (
        id BIGINT PRIMARY KEY, name TEXT, created_at BIGINT, updated_at BIGINT)""",
}


def config():
    return json.load(open("/opt/airflow/config.json"))


def baza():
    db = config()["db"]
    return psycopg2.connect(host=db["host"], port=db["port"], dbname=db["dbname"],
                            user=db["user"], password=db["password"])


# 1. Bazada jadvallar bo'lmasa, yaratadi
def jadvallarni_yarat():
    conn = baza()
    cur = conn.cursor()
    for nom in JADVALLAR:
        cur.execute(JADVAL_SQL[nom])
    conn.commit()
    conn.close()
    print("Jadvallar tayyor:", JADVALLAR)


# 2. EXTRACT: amoCRM API'dan hamma sahifalarni tortadi
def tort(nom):
    cfg = config()
    # DEMO rejim: amoCRM ga ulanmasdan, dags/demo_data/ ichidagi test fayllardan o'qiydi
    if cfg.get("source", "api") == "demo":
        yol = os.path.join(os.path.dirname(__file__), "demo_data", f"{nom}.json")
        royxat = json.load(open(yol, encoding="utf-8"))
        print(f"{nom}: DEMO fayldan {len(royxat)} ta yozuv olindi")
        return royxat
    domen = cfg.get("domain", "amocrm.ru")
    url = f"https://{cfg['subdomain']}.{domen}/api/v4/{nom}"
    head = {"Authorization": f"Bearer {cfg['access_token']}"}
    hammasi = []
    sahifa = 1
    while True:
        r = requests.get(url, headers=head, params={"limit": 250, "page": sahifa})
        if r.status_code == 204:  # ma'lumot qolmagan
            break
        if r.status_code == 401:
            raise Exception("401: config.json dagi subdomain yoki access_token noto'g'ri")
        r.raise_for_status()
        royxat = r.json()["_embedded"][nom]
        hammasi += royxat
        if len(royxat) < 250:
            break
        sahifa += 1
    print(f"{nom}: amoCRM dan {len(hammasi)} ta yozuv olindi")
    return hammasi


# 3. LOAD: bazaga yozadi (avval tozalaydi, shuning uchun qayta run qilsa xato bermaydi)
def yukla(nom, qatorlar):
    conn = baza()
    cur = conn.cursor()
    cur.execute(f"TRUNCATE {nom}")
    ust = USTUNLAR[nom]
    sql = f"INSERT INTO {nom} ({','.join(ust)}) VALUES ({','.join(['%s'] * len(ust))})"
    for q in qatorlar:
        cur.execute(sql, [q.get(u) for u in ust])
    conn.commit()
    conn.close()
    print(f"{nom}: bazaga {len(qatorlar)} ta yozuv yuklandi")


def jadval_yukla(nom):
    yukla(nom, tort(nom))


with DAG(
    "amocrm_etl",
    start_date=datetime(2024, 1, 1),
    schedule=None,  # faqat qo'lda Run bosilganda ishlaydi
    catchup=False,
    default_args={"retries": 1},
    doc_md="amoCRM dan " + ", ".join(JADVALLAR) + " jadvallarini bazaga yuklaydi.",
) as dag:
    birinchi = PythonOperator(task_id="jadvallarni_yarat", python_callable=jadvallarni_yarat)
    oldingi = birinchi
    for n in JADVALLAR:  # ketma-ket: yarat -> leads -> contacts -> companies
        t = PythonOperator(task_id=f"yukla_{n}", python_callable=jadval_yukla, op_kwargs={"nom": n})
        oldingi >> t
        oldingi = t
