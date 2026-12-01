"""A tiny hand-made taxi dataset for the tests (no AWS, no database needed).

5 trips. Problems hidden on purpose:
  - trip 2: negative fare, dropoff BEFORE pickup
  - trip 3: negative trip distance, 12 passengers
  - trip 4: exact duplicate of trip 1
  - trip 5: passenger_count is missing (null)
"""

from datetime import datetime

import pandas as pd


# Build the sample as a DataFrame with pyarrow types, like the real pipeline reads it
def make_sample_trips():
    df = pd.DataFrame({
        "lpep_pickup_datetime": [datetime(2024, 6, 1, 8, 0), datetime(2024, 6, 1, 9, 0),
                                 datetime(2024, 6, 2, 10, 0), datetime(2024, 6, 1, 8, 0),
                                 datetime(2024, 6, 3, 11, 0)],
        "lpep_dropoff_datetime": [datetime(2024, 6, 1, 8, 20), datetime(2024, 6, 1, 8, 50),
                                  datetime(2024, 6, 2, 10, 30), datetime(2024, 6, 1, 8, 20),
                                  datetime(2024, 6, 3, 11, 15)],
        "passenger_count": [1, 2, 12, 1, None],
        "trip_distance": [2.0, 3.0, -1.0, 2.0, 4.0],
        "fare_amount": [10.0, -5.0, 20.0, 10.0, 15.0],
        "tip_amount": [1.0, 0.0, 2.0, 1.0, 3.0],
        "total_amount": [12.0, -4.0, 25.0, 12.0, 20.0],
    })
    # Set the same types as the real TLC files. (convert_dtypes() would guess, and it turns
    # whole-number floats like 10.0 into int64, which is not what the real data has.)
    return df.astype({
        "lpep_pickup_datetime": "timestamp[us][pyarrow]",
        "lpep_dropoff_datetime": "timestamp[us][pyarrow]",
        "passenger_count": "int64[pyarrow]",
        "trip_distance": "double[pyarrow]",
        "fare_amount": "double[pyarrow]",
        "tip_amount": "double[pyarrow]",
        "total_amount": "double[pyarrow]",
    })


# Same data plus the metadata columns that ingest adds
def make_sample_with_metadata():
    df = make_sample_trips()
    df["run_id"] = "2024-06_test"
    df["source_file"] = "green_tripdata_2024-06.parquet"
    df["ingested_at"] = datetime(2026, 12, 1)
    return df
