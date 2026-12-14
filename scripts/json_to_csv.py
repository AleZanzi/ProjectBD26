import csv
import json
import sys

# Colonne da mantenere per ciascun dataset
COLUMNS = {
    "review": ["review_id", "user_id", "business_id", "stars", "date"],
    "user": [
        "user_id",
        "review_count",
        "yelping_since",
        "average_stars",
        "fans",
        "elite",
    ],
    "business": [
        "business_id",
        "name",
        "city",
        "state",
        "stars",
        "review_count",
        "is_open",
        "categories",
    ],
}


def convert(kind: str, src: str, dst: str) -> None:
    cols = COLUMNS[kind]
    n = 0
    with open(src, encoding="utf-8") as fin, open(
        dst, "w", encoding="utf-8", newline=""
    ) as fout:
        writer = csv.writer(fout)
        writer.writerow(cols)  # intestazione
        for line in fin:
            rec = json.loads(line)
            writer.writerow(["" if rec.get(c) is None else rec[c] for c in cols])
            n += 1
            if n % 500_000 == 0:
                print(f"{kind}: {n} righe...")
    print(f"{kind}: fatto, {n} righe -> {dst}")


if __name__ == "__main__":
    if len(sys.argv) != 4 or sys.argv[1] not in COLUMNS:
        sys.exit(
            "Uso: python json_to_csv.py <review|user|business> <input.json> <output.csv>"
        )
    convert(*sys.argv[1:])
