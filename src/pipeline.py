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