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