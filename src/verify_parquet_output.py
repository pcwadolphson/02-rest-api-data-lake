import pandas as pd

df = pd.read_parquet("data/lake/raw/open_meteo/ottawa/year=2024/month=01/day=01/data.parquet")
print(df.dtypes)
print(df.head())