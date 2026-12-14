import csv
import io
import zlib
from pathlib import Path

RAW = Path("datasets/raw")
OUT = Path("datasets/sample")
OUT.mkdir(parents=True, exist_ok=True)

MAX_BYTES = int(9.5 * 1024 * 1024)  # margine di sicurezza sotto i 10 MB
BUCKETS = 10_000  # granularità del campionamento
START = 100  # parto dall'1% degli utenti (100/10000)
STEP = 0.95  # se sforo, riduco il campione del 5%


def bucket(user_id: str) -> int:
    # hash deterministico (hash() di Python cambia a ogni esecuzione)
    return zlib.crc32(user_id.encode("utf-8")) % BUCKETS


def to_line(row) -> str:
    buf = io.StringIO()
    csv.writer(buf, lineterminator="\n").writerow(row)
    return buf.getvalue()


def load(name, keep):
    """Legge un CSV e tiene solo le righe per cui keep(row) è True."""
    with (RAW / f"{name}.csv").open(encoding="utf-8", newline="") as f:
        r = csv.reader(f)
        header = next(r)
        rows = [row for row in r if keep(row)]
    return header, rows


# 1) review degli utenti campionati (user_id = colonna 1)
rev_h, rev_rows = load("review", lambda r: bucket(r[1]) < START)
cand_users = {r[1] for r in rev_rows}
cand_biz = {r[2] for r in rev_rows}
print(f"Review candidate: {len(rev_rows)}")

# 2) user e business referenziati (chiave = colonna 0)
usr_h, usr_rows = load("user", lambda r: r[0] in cand_users)
bus_h, bus_rows = load("business", lambda r: r[0] in cand_biz)
users = {r[0]: r for r in usr_rows}
biz = {r[0]: r for r in bus_rows}

# 3) tengo solo review con entrambi i riferimenti validi
reviews = [(bucket(r[1]), r) for r in rev_rows if r[1] in users and r[2] in biz]

# 4) dimensioni in byte di ogni riga, calcolate una volta sola
size_rev = [len(to_line(r).encode()) for _, r in reviews]
size_usr = {k: len(to_line(r).encode()) for k, r in users.items()}
size_bus = {k: len(to_line(r).encode()) for k, r in biz.items()}
header_bytes = sum(len(to_line(h).encode()) for h in (rev_h, usr_h, bus_h))

# 5) riduco la soglia finché il totale sta nel limite
threshold = START
while True:
    idx = [i for i, (b, _) in enumerate(reviews) if b < threshold]
    uids = {reviews[i][1][1] for i in idx}
    bids = {reviews[i][1][2] for i in idx}
    total = (
        header_bytes
        + sum(size_rev[i] for i in idx)
        + sum(size_usr[u] for u in uids)
        + sum(size_bus[b] for b in bids)
    )
    if total <= MAX_BYTES or threshold <= 1:
        break
    threshold = max(1, int(threshold * STEP))

# 6) scrittura
sel_reviews = [reviews[i][1] for i in idx]
outputs = {
    "review_sample.csv": (rev_h, sel_reviews),
    "user_sample.csv": (usr_h, [users[u] for u in sorted(uids)]),
    "business_sample.csv": (bus_h, [biz[b] for b in sorted(bids)]),
}
for fname, (header, rows) in outputs.items():
    with (OUT / fname).open("w", encoding="utf-8", newline="") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow(header)
        w.writerows(rows)

# 7) statistiche per capire se il campione è utile
per_user = {}
for r in sel_reviews:
    per_user[r[1]] = per_user.get(r[1], 0) + 1
state_idx = bus_h.index("state")
states = {biz[b][state_idx] for b in bids}

print("\n--- RISULTATO ---")
print(f"Review:   {len(sel_reviews)}")
print(
    f"User:     {len(uids)}  (review/utente: media "
    f"{len(sel_reviews)/len(uids):.1f}, max {max(per_user.values())})"
)
print(f"Business: {len(bids)}  (stati distinti: {len(states)})")
real = sum((OUT / f).stat().st_size for f in outputs)
print(
    f"Dimensione totale: {real/1024/1024:.2f} MB "
    f"({'OK' if real <= 10*1024*1024 else 'SOPRA IL LIMITE'})"
)
