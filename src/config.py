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
