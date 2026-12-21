# This was used to create sample parquet files


import pandas as pd

df = pd.DataFrame({
    "user_id": range(1, 101),
    "name": [f"User_{i}" for i in range(1, 101)],
    "age": [18 + (i % 43) for i in range(1, 101)],
    "city": [
        ["Pune", "Mumbai", "Delhi", "Bengaluru", "Hyderabad"][i % 5]
        for i in range(1, 101)
    ],
    "signup_date": pd.date_range(
        "2026-01-01", periods=100
    ),
    "is_active": [i % 4 != 0 for i in range(1, 101)],
    "total_orders": [(i * 7) % 25 for i in range(1, 101)],
    "total_spend": [
        round((i * 137.5) % 12000 + 99.99, 2)
        for i in range(1, 101)
    ]
})

df.to_parquet(
    "experimental_users.parquet",
    engine="pyarrow",
    index=False,
    row_group_size=20,
    compression="snappy"
)

print("Parquet file created successfully!")
