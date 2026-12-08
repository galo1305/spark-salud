"""Generate wholly fictional data, never derived from the original patient records."""
import csv
import random
from datetime import date, timedelta
from pathlib import Path

def main():
    rng = random.Random(42)
    path = Path("data/atenciones_sinteticas.csv")
    path.parent.mkdir(exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f, delimiter=";")
        writer.writerow(["VFECNACPAC_ATE","VFECPRES_ATE","VPRIDIAGCIE_ATE","VSEXOPAC_ATE","VUBIGEOIPRESS_ATE","VTITPRORESPRES_ATE"])
        for _ in range(600):
            birth = date(1940,1,1) + timedelta(days=rng.randrange(31000))
            visit = date(2026,1,1) + timedelta(days=rng.randrange(300))
            writer.writerow([birth.strftime("%Y%m%d"),visit.strftime("%Y%m%d"),rng.choice(["A09","J06","K02","M54","Z00"]),rng.choice(["1","2"]),f"{rng.choice([4,7,13,15,20]):02d}0101",rng.choice(["01","02","03"])])
    print(f"Generated {path}: 600 fictional records")

if __name__ == "__main__":
    main()
