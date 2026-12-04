from pathlib import Path
from zipfile import ZipFile
import argparse
import shutil

RAW = Path("/data/raw")
OUT = Path("/data/extraidos")

def main():
    parser = argparse.ArgumentParser(description="Extrai os ZIPs oficiais do CNPJ.")
    parser.add_argument("--overwrite", action="store_true")
    args = parser.parse_args()
    OUT.mkdir(parents=True, exist_ok=True)
    archives = sorted(RAW.glob("*.zip"))
    if not archives:
        raise SystemExit(f"Nenhum .zip encontrado em {RAW}")
    for archive in archives:
        target = OUT / f"{archive.stem}.csv"
        if target.exists() and not args.overwrite:
            print(f"[pulado] {target.name}")
            continue
        with ZipFile(archive) as zf:
            members = [m for m in zf.namelist() if not m.endswith("/")]
            if not members:
                print(f"[vazio] {archive.name}")
                continue
            member = max(members, key=lambda m: zf.getinfo(m).file_size)
            tmp = target.with_suffix(".csv.tmp")
            with zf.open(member) as src, tmp.open("wb") as dst:
                shutil.copyfileobj(src, dst, 8 * 1024 * 1024)
            tmp.replace(target)
        print(f"[ok] {archive.name} -> {target.name}")

if __name__ == "__main__":
    main()
