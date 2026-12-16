import pandas as pd
from common import COLUMNS, ZONES, date_range, files


def query(n):
    start, end = date_range(n)
    df = pd.concat([pd.read_parquet(p, columns=COLUMNS) for p in files(n)], ignore_index=True)
    df = df[
        (df["fare_amount"] > 0)
        & (df["trip_distance"] > 0)
        & (df["tpep_pickup_datetime"] >= start)
        & (df["tpep_pickup_datetime"] < end)
    ]
    # bez keep_default_na=False zniknęłaby dzielnica o nazwie "N/A"
    zones = pd.read_csv(ZONES, usecols=["LocationID", "Borough"], keep_default_na=False)
    df = df.merge(zones, left_on="PULocationID", right_on="LocationID", how="inner")
    df["hour"] = df["tpep_pickup_datetime"].dt.hour
    return (
        df.groupby(["Borough", "hour"], as_index=False)
        .agg(trips=("fare_amount", "size"), avg_fare=("fare_amount", "mean"))
        .sort_values(["Borough", "hour"], ignore_index=True)
    )