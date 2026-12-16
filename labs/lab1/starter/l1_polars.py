import polars as pl
from common import COLUMNS, ZONES, date_range, files


def query(n):
    start, end = date_range(n)
    zones = pl.scan_csv(ZONES).select(pl.col("LocationID").cast(pl.Int64), pl.col("Borough"))
    # pliki z 2025 mają dodatkową kolumnę, więc z każdego wybieramy te same 4
    trips = pl.concat([
        pl.scan_parquet(p).select(COLUMNS).with_columns(pl.col("PULocationID").cast(pl.Int64))
        for p in files(n)
    ])
    return (
        trips
        .filter(
            pl.col("fare_amount") > 0,
            pl.col("trip_distance") > 0,
            pl.col("tpep_pickup_datetime") >= start,
            pl.col("tpep_pickup_datetime") < end,
        )
        .join(zones, left_on="PULocationID", right_on="LocationID", how="inner")
        .group_by("Borough", pl.col("tpep_pickup_datetime").dt.hour().alias("hour"))
        .agg(pl.len().alias("trips"), pl.col("fare_amount").mean().alias("avg_fare"))
        .sort("Borough", "hour")
        .collect(engine="streaming")
        .to_pandas()
    )