# amoCRM ga test ma'lumot qo'shadi (kompaniya, kontakt, sdelka).
# Ishlatish:  pip install requests   va   python seed_test_data.py
import json
import random
import requests

cfg = json.load(open("config.json"))
domen = cfg.get("domain", "amocrm.ru")
BASE = f"https://{cfg['subdomain']}.{domen}/api/v4"
HEAD = {"Authorization": f"Bearer {cfg['access_token']}"}


def yubor(yol, malumot, kalit):
    r = requests.post(BASE + yol, json=malumot, headers=HEAD)
    if r.status_code not in (200, 201):
        print("XATO:", yol, r.status_code, r.text)
        raise SystemExit
    print("OK:", yol, "-", len(malumot), "ta yaratildi")
    return r.json()["_embedded"][kalit]


kompaniya_nomlari = ["Orient Savdo", "Tashkent Logistika", "Silk Road Tour", "Smart IT", "Fayz Qurilish"]
kompaniyalar = yubor("/companies", [{"name": n} for n in kompaniya_nomlari], "companies")

ismlar = ["Aziz", "Dilnoza", "Bobur", "Malika", "Jasur", "Nodira", "Sardor", "Zilola", "Otabek", "Madina"]
kontaktlar = yubor("/contacts", [{"name": n} for n in ismlar], "contacts")

sdelkalar = []
for i in range(15):
    sdelkalar.append({
        "name": f"Sdelka #{i + 1}",
        "price": random.randint(1, 50) * 100000,
        "_embedded": {
            "contacts": [{"id": random.choice(kontaktlar)["id"]}],
            "companies": [{"id": random.choice(kompaniyalar)["id"]}],
        },
    })
yubor("/leads", sdelkalar, "leads")

print("Tayyor! amoCRM ni tekshiring.")
