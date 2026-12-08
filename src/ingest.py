import urllib.request
from pathlib import Path

URL = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet"
DEST = Path("data/bronze/yellow_tripdata_2024-01.parquet")

def main():
    DEST.parent.mkdir(parents=True, exist_ok=True)
    print(f"Downloading {URL}")
    urllib.request.urlretrieve(URL, DEST)
    size_mb = DEST.stat().st_size / 1_000_000
    print(f"Saved {DEST} ({size_mb:.1f} MB)")

if __name__ == "__main__":
        main()
