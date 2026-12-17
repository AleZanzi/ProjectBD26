"""Replica user.csv e review.csv k volte; business.csv viene copiato invariato.

Uso: python3 replicate.py <cartella_input> <cartella_output> <k>
"""

import csv
import shutil
import sys
from pathlib import Path


def replicate(src, dst, id_columns, k):
    with open(dst, "w", newline="", encoding="utf-8") as out:
        writer = csv.writer(out, lineterminator="\n")
        # Una passata sul file originale per ogni copia: usa pochissima memoria
        for copy in range(k):
            with open(src, newline="", encoding="utf-8") as f:
                reader = csv.reader(f)
                header = next(reader)
                if copy == 0:
                    writer.writerow(header)
                positions = [header.index(c) for c in id_columns]
                for row in reader:
                    for i in positions:
                        row[i] = f"{row[i]}_{copy}"
                    writer.writerow(row)
            print(f"{dst.name}: copia {copy + 1}/{k}", flush=True)


def main():
    if len(sys.argv) != 4:
        sys.exit(__doc__)
    source, target, k = Path(sys.argv[1]), Path(sys.argv[2]), int(sys.argv[3])
    if source.resolve() == target.resolve():
        sys.exit("Input e output devono essere cartelle diverse")
    target.mkdir(parents=True, exist_ok=True)

    replicate(source / "user.csv", target / "user.csv", ["user_id"], k)
    replicate(source / "review.csv", target / "review.csv", ["review_id", "user_id"], k)
    shutil.copyfile(source / "business.csv", target / "business.csv")

    total = sum(
        (target / f"{n}.csv").stat().st_size for n in ("user", "review", "business")
    )
    print(f"Dimensione totale: {total / 1e9:.2f} GB")


if __name__ == "__main__":
    main()
