# Project 02 — REST API to Parquet Data Lake

**Level:** Beginner

**Stack:** Python, requests, pandas, Parquet, Azure Data Lake Storage Gen2 (or local)

**Estimated Time:** 5–8 hours

**GitHub Topics:** `python` `rest-api` `parquet` `data-lake` `azure-adls` `data-engineering`

---

## Overview

Build a pipeline that pulls data from a public REST API on a schedule, flattens nested JSON, and writes partitioned Parquet files to a data lake (ADLS Gen2 or local filesystem). This mirrors exactly how bronze-layer ingestion works in production lakehouses.

---

## What You'll Build

```
rest-api-data-lake/
├── src/
│   ├── extract.py            # HTTP client with retry logic
│   ├── transform.py          # Flatten JSON, enforce schema
│   ├── load.py               # Write partitioned Parquet to ADLS or local
│   ├── pipeline.py           # Orchestrate the full run
│   └── config.py             # Centralised config from env vars
├── tests/
│   ├── test_extract.py
│   ├── test_transform.py
│   └── test_load.py
├── data/
│   └── lake/                 # Local lake root (if not using ADLS)
│       └── raw/
│           └── open_meteo/
│               └── year=2024/month=01/day=15/
│                   └── data.parquet
├── .env.example
├── pyproject.toml
└── README.md
```

---

## API Source

Use the **Open-Meteo Weather API** (free, no key required):

* Docs: [https://open-meteo.com/en/docs](https://open-meteo.com/en/docs)
* Historical hourly weather data for any location
* Returns nested JSON with arrays for each variable

Example request:

```
https://archive-api.open-meteo.com/v1/archive
  ?latitude=45.42&longitude=-75.69
  &start_date=2024-01-01&end_date=2024-01-31
  &hourly=temperature_2m,precipitation,windspeed_10m
```

---

## Skills Practiced

| Skill                | Details                                             |
| -------------------- | --------------------------------------------------- |
| REST API consumption | `requests.Session`, headers, query params         |
| Retry logic          | Exponential backoff with `tenacity`               |
| JSON flattening      | Convert nested arrays to tabular rows               |
| Schema enforcement   | Validate fields before writing                      |
| Parquet output       | `pandas.to_parquet()`with `pyarrow`engine       |
| Hive partitioning    | Write to `year=YYYY/month=MM/day=DD/`path pattern |
| ADLS Gen2 (optional) | `azure-storage-file-datalake`SDK                  |
| Idempotent writes    | Overwrite partition if it already exists            |

---

## Step-by-Step Instructions

### 1. Initialize Project

```bash
uv init rest-api-data-lake
cd rest-api-data-lake
uv add requests pandas pyarrow tenacity python-dotenv pytest
# Optional for ADLS:
uv add azure-storage-file-datalake azure-identity
```

### 2. config.py

```python
# src/config.py
import os
from dataclasses import dataclass
from dotenv import load_dotenv

load_dotenv()

@dataclass(frozen=True)
class Config:
    api_base_url: str = "https://archive-api.open-meteo.com/v1/archive"
    latitude: float = float(os.getenv("LATITUDE", "45.42"))       # Ottawa
    longitude: float = float(os.getenv("LONGITUDE", "-75.69"))
    lake_root: str = os.getenv("LAKE_ROOT", "data/lake/raw")
    adls_account: str | None = os.getenv("ADLS_ACCOUNT")
    adls_container: str = os.getenv("ADLS_CONTAINER", "raw")
    use_adls: bool = os.getenv("USE_ADLS", "false").lower() == "true"

CONFIG = Config()
```

### 3. extract.py — HTTP Client with Retry

```python
# src/extract.py
import logging
from datetime import date
import requests
from tenacity import retry, stop_after_attempt, wait_exponential

logger = logging.getLogger(__name__)

HOURLY_VARS = ["temperature_2m", "precipitation", "windspeed_10m", "weathercode"]

@retry(stop=stop_after_attempt(3), wait=wait_exponential(multiplier=1, min=2, max=10))
def fetch_weather(
    base_url: str,
    latitude: float,
    longitude: float,
    start_date: date,
    end_date: date,
) -> dict:
    params = {
        "latitude": latitude,
        "longitude": longitude,
        "start_date": start_date.isoformat(),
        "end_date": end_date.isoformat(),
        "hourly": ",".join(HOURLY_VARS),
        "timezone": "America/Toronto",
    }
    logger.info(f"Fetching {start_date} → {end_date}")
    response = requests.get(base_url, params=params, timeout=30)
    response.raise_for_status()
    return response.json()
```

### 4. transform.py — Flatten JSON to DataFrame

```python
# src/transform.py
import logging
from datetime import date
import pandas as pd

logger = logging.getLogger(__name__)

def transform(raw: dict, fetch_date: date) -> pd.DataFrame:
    """Flatten Open-Meteo hourly JSON to a flat DataFrame."""
    hourly = raw.get("hourly", {})
    if not hourly or "time" not in hourly:
        raise ValueError("Unexpected API response structure")

    df = pd.DataFrame(hourly)
    df = df.rename(columns={"time": "observed_at"})
    df = df.assign(
        observed_at=pd.to_datetime(df["observed_at"]),
        latitude=raw["latitude"],
        longitude=raw["longitude"],
        fetch_date=fetch_date.isoformat(),
    )

    # Drop rows where all weather values are null
    weather_cols = [c for c in df.columns if c not in ("observed_at", "latitude", "longitude", "fetch_date")]
    df = df.dropna(subset=weather_cols, how="all")

    logger.info(f"Transformed {len(df):,} hourly records")
    return df

```


### 5. load.py — Write Partitioned Parquet

```python
# src/load.py
import logging
from pathlib import Path
from datetime import date
import pandas as pd

logger = logging.getLogger(__name__)

def load_local(df: pd.DataFrame, lake_root: str, dataset: str, partition_date: date) -> Path:
    """Write DataFrame to partitioned Parquet on local filesystem."""
    partition_path = Path(lake_root) / dataset / (
        f"year={partition_date.year}/"
        f"month={partition_date.month:02d}/"
        f"day={partition_date.day:02d}"
    )
    partition_path.mkdir(parents=True, exist_ok=True)
    output_file = partition_path / "data.parquet"
    df.to_parquet(output_file, index=False, engine="pyarrow", compression="snappy")
    logger.info(f"Written {len(df):,} rows → {output_file}")
    return output_file


def load_adls(df: pd.DataFrame, account: str, container: str, blob_path: str) -> None:
    """Upload Parquet to ADLS Gen2 using DefaultAzureCredential."""
    from azure.identity import DefaultAzureCredential
    from azure.storage.filedatalake import DataLakeServiceClient
    import io

    buffer = io.BytesIO()
    df.to_parquet(buffer, index=False, engine="pyarrow", compression="snappy")
    buffer.seek(0)

    credential = DefaultAzureCredential()
    service = DataLakeServiceClient(
        account_url=f"https://{account}.dfs.core.windows.net",
        credential=credential,
    )
    fs = service.get_file_system_client(container)
    file_client = fs.get_file_client(blob_path)
    file_client.upload_data(buffer, overwrite=True)
    logger.info(f"Uploaded → adls://{account}/{container}/{blob_path}")
```

### 6. pipeline.py

```python
# src/pipeline.py
import logging
from datetime import date, timedelta
from config import CONFIG
from extract import fetch_weather
from transform import transform
from load import load_local, load_adls

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

DATASET = "open_meteo/ottawa"

def run(start: date, end: date) -> None:
    raw = fetch_weather(CONFIG.api_base_url, CONFIG.latitude, CONFIG.longitude, start, end)
    df = transform(raw, fetch_date=date.today())

    if CONFIG.use_adls:
        blob_path = f"raw/{DATASET}/year={start.year}/month={start.month:02d}/data.parquet"
        load_adls(df, CONFIG.adls_account, CONFIG.adls_container, blob_path)
    else:
        load_local(df, CONFIG.lake_root, DATASET, start)

if __name__ == "__main__":
    # Ingest last 30 days
    end = date.today() - timedelta(days=1)
    start = end - timedelta(days=29)
    run(start, end)
```

### 7. Verify Parquet Output

```python
import pandas as pd

df = pd.read_parquet("data/lake/raw/open_meteo/ottawa/year=2024/month=01/day=01/data.parquet")
print(df.dtypes)
print(df.head())
```

---

## ADLS Gen2 Setup (Optional)

```bash
# Create storage account and container via Azure CLI
az storage account create \
  --name myportfoliolake \
  --resource-group rg-portfolio \
  --location canadacentral \
  --sku Standard_LRS \
  --kind StorageV2 \
  --hierarchical-namespace true

az storage fs create \
  --name raw \
  --account-name myportfoliolake
```

Authenticate locally with:

```bash
az login
```

---

## Running

```bash
# Local mode
uv run python src/pipeline.py

# ADLS mode
USE_ADLS=true uv run python src/pipeline.py
```

---

## Stretch Goals

* [ ] Parameterise via CLI: `--start 2024-01-01 --end 2024-01-31`
* [ ] Add multiple city locations (loop over a config list)
* [ ] Read back all partitions with `pd.read_parquet("data/lake/raw/", engine="pyarrow")`
* [ ] Query with DuckDB: `SELECT AVG(temperature_2m) FROM read_parquet('data/lake/**/*.parquet')`
* [ ] Schedule daily runs with GitHub Actions

---

## What to Show on GitHub

* Sample Parquet file committed (small) or screenshot of partition structure
* DuckDB query screenshot showing data can be read back
* Diagram showing the partition layout
