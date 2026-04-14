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