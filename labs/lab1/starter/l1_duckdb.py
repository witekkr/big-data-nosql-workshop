import duckdb
from common import ZONES, date_range, files


def query(n):
    start, end = date_range(n)
    con = duckdb.connect()
    return con.execute(
        """
        SELECT z.Borough,
               hour(t.tpep_pickup_datetime) AS hour,
               count(*) AS trips,
               avg(t.fare_amount) AS avg_fare
        FROM read_parquet($files) AS t
        JOIN read_csv($zones, header = true) AS z
          ON t.PULocationID = z.LocationID
        WHERE t.fare_amount > 0
          AND t.trip_distance > 0
          AND t.tpep_pickup_datetime >= $start
          AND t.tpep_pickup_datetime < $end
        GROUP BY ALL
        ORDER BY ALL
        """,
        {"files": files(n), "zones": str(ZONES), "start": start, "end": end},
    ).df()