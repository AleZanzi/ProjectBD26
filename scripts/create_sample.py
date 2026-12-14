
import json
from pathlib import Path

RAW = Path("datasets/raw")
OUT = Path("datasets/sample")

REVIEW_FILE = RAW / "yelp_academic_dataset_review.json"
USER_FILE = RAW / "yelp_academic_dataset_user.json"
BUSINESS_FILE = RAW / "yelp_academic_dataset_business.json"

MAX_REVIEWS = 300
MAX_SIZE = 10 * 1024 * 1024  # 10 MB

OUT.mkdir(parents=True, exist_ok=True)

# 1. Legge un campione di recensioni
reviews = []

with REVIEW_FILE.open("r", encoding="utf-8") as f:
    for line in f:
        reviews.append(json.loads(line))
        if len(reviews) >= MAX_REVIEWS:
            break

user_ids = {r["user_id"] for r in reviews}
business_ids = {r["business_id"] for r in reviews}

print(f"Recensioni selezionate: {len(reviews)}")
print(f"Utenti da cercare: {len(user_ids)}")
print(f"Business da cercare: {len(business_ids)}")

# 2. Cerca gli utenti corrispondenti
users = {}

with USER_FILE.open("r", encoding="utf-8") as f:
    for line in f:
        obj = json.loads(line)
        if obj["user_id"] in user_ids:
            users[obj["user_id"]] = obj

# 3. Cerca i business corrispondenti
businesses = {}

with BUSINESS_FILE.open("r", encoding="utf-8") as f:
    for line in f:
        obj = json.loads(line)
        if obj["business_id"] in business_ids:
            businesses[obj["business_id"]] = obj

# 4. Mantiene solo recensioni con entrambi i riferimenti validi
valid_reviews = [
    r for r in reviews
    if r["user_id"] in users
    and r["business_id"] in businesses
]

# 5. Scrive i tre file JSONL
outputs = {
    "review_sample.json": valid_reviews,
    "user_sample.json": list(users.values()),
    "business_sample.json": list(businesses.values())
}

for filename, records in outputs.items():
    path = OUT / filename
    with path.open("w", encoding="utf-8") as f:
        for record in records:
            f.write(json.dumps(record, ensure_ascii=False) + "\n")

# 6. Verifica dimensione complessiva
total_size = sum(
    (OUT / filename).stat().st_size
    for filename in outputs
)

print("\n--- RISULTATO ---")
print(f"Review valide: {len(valid_reviews)}")
print(f"User trovati: {len(users)}")
print(f"Business trovati: {len(businesses)}")
print(f"Dimensione totale: {total_size / 1024 / 1024:.2f} MB")

if total_size > MAX_SIZE:
    print("ATTENZIONE: il campione supera 10 MB.")
else:
    print("OK: campione entro il limite di 10 MB.")
