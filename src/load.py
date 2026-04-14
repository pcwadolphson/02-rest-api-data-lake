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