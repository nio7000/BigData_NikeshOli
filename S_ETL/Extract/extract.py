# extract.py
import sys, shutil
from pathlib import Path

def main():
    # Project root = S_ETL
    ROOT = Path(__file__).resolve().parents[1]
    data_dir = ROOT / "Data"
    staged_dir = data_dir / "_staged"
    staged_dir.mkdir(parents=True, exist_ok=True)

    # default file name (you can pass a different csv as arg[1] if needed)
    src = data_dir / "imdb_top_1000.csv"
    if len(sys.argv) >= 2:
        src = Path(sys.argv[1]).expanduser().resolve()

    if not src.exists():
        print(f"ERROR: CSV not found: {src}")
        sys.exit(2)

    dst = staged_dir / "imdb_top_1000.csv"
    shutil.copy2(src, dst)
    print(f"✓ Staged: {src} -> {dst}")

if __name__ == "__main__":
    main()
