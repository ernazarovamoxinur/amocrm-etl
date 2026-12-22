# amoCRM -> PostgreSQL ETL (Airflow + Docker)

amoCRM dan **leads, contacts, companies** jadvallarini API orqali olib,
PostgreSQL bazaga yuklaydi. Airflow Docker ichida ishlaydi.
Bitta tugma (Trigger) bilan hamma jadval ketma-ket yuklanadi.

## Kerak bo'lgan narsalar
- Docker Desktop (ishlab turgan bo'lishi kerak)
- Git
- amoCRM akkaunt va uzoq muddatli token

## Tez boshlash (5 qadam)

### 1. Loyihani yuklab olish
```bash
git clone <REPOZITORIY_MANZILI>
cd amocrm-etl
```

### 2. Sozlama faylini yaratish (FAQAT SHU FAYL O'ZGARADI)
```bash
cp config.example.json config.json
```
`config.json` ni oching va o'zingiznikini yozing:

| Maydon | Nima |
|---|---|
| source | `api` = amoCRM'dan oladi. `demo` = test fayllardan oladi (token kerak emas) |
| subdomain | amoCRM manzilidagi nom. `xxx.amocrm.ru` bo'lsa, faqat `xxx` |
| domain | `amocrm.ru` (kommo bo'lsa `kommo.com`) |
| access_token | uzoq muddatli token (pastda qanday olish yozilgan) |
| db.host | baza manzili. Docker ichidagi test baza uchun `postgres_data` qoldiring |
| db.port | `5432` (test baza uchun o'zgartirmang) |
| db.dbname, user, password | baza nomi, login, parol |

O'z bazangizga yuklamoqchi bo'lsangiz, `db` qismiga o'z bazangiz ma'lumotini yozing
(kompyuteringizdagi bazaga Docker ichidan ulanish uchun host: `host.docker.internal`).
Jadvallar bazada yo'q bo'lsa, dastur o'zi yaratadi.

### 3. Ishga tushirish
```bash
docker compose up -d
```
Airflow tayyor bo'lishi uchun 1-2 daqiqa kuting.

### 4. Airflow'ga kirish
Parolni olish:
```bash
docker compose exec airflow cat /opt/airflow/standalone_admin_password.txt
```
Brauzerda `http://localhost:8080` oching. Login: `admin`, parol: yuqoridagi qator
(oxiridagi `%` belgisi parolga kirmaydi).

### 5. Run qilish
1. Ro'yxatdan **amocrm_etl** ni toping, chapdagi o'chirg'ichni yoqing.
2. O'ngdagi **Trigger (play)** tugmasini bosing.
3. Tasklar ketma-ket bajariladi:
   `jadvallarni_yarat` -> `yukla_leads` -> `yukla_contacts` -> `yukla_companies`.
   Hammasi yashil bo'lsa, tayyor.

## Natijani tekshirish
```bash
docker compose exec postgres_data psql -U etl -d etl_db -c "select count(*) from leads;"
```
Yoki DBeaver/pgAdmin bilan: host `localhost`, port `5433`, baza `etl_db`, user `etl`, parol `etl123`.

## amoCRM tokenini olish
1. amoCRM -> **amoМаркет** -> yuqori o'ngdagi **...** -> **Создать интеграцию** (Внешняя интеграция).
2. Maydonlar: ssylka `https://example.com`, **Предоставить доступ: Все** belgilang, nom va tavsif yozing, saqlang
   (pochtaga kelgan 6 xonali kodni kiriting).
3. **amoМаркет -> Установленные** -> integratsiya -> **Ключи и доступы** -> **Сгенерировать долгосрочный токен**.
4. Tokenni nusxalab `config.json` dagi `access_token` ga qo'ying.
Token **aynan shu subdomendagi** akkauntda yaratilgan bo'lishi kerak.

## amoCRM'ga test ma'lumot qo'shish (ixtiyoriy)
Akkaunt bo'sh bo'lsa:
```bash
pip3 install requests
python3 seed_test_data.py
```

## To'xtatish
```bash
docker compose down
```
Baza ma'lumotlari saqlanib qoladi. Hammasini tozalash uchun: `docker compose down -v`.

## Xatolar
- `401`: `subdomain` yoki `access_token` noto'g'ri (token boshqa akkauntniki bo'lishi mumkin).
- `port is already allocated`: 5433 yoki 8080 port band. Boshqa Docker konteynerini to'xtating.
- Task qizil: Airflow'da taskni bosing -> **Logs**.
- Qayta Run qilish xavfsiz: jadvallar har safar tozalanib qayta yuklanadi.
- `source: demo` bo'lsa, token kerak emas, dastur `dags/demo_data/` dagi test fayllardan o'qiydi.

## Yangi jadval qo'shish
`dags/amocrm_etl.py` da `JADVALLAR`, `USTUNLAR` va `JADVAL_SQL` ga yangi jadval qo'shing.
