"""Read into pandas and polars. Needs pyarrow, pandas and polars installed.

    python examples/dataframes.py
"""

from stair_sdk import Client, TruncatedResultError


def main() -> None:
    with Client.connect() as client:
        result = client.table("orders").select().limit(1000).execute()
        try:
            df = result.to_pandas()
        except TruncatedResultError:
            # The table has more rows than this page; convert the page anyway.
            df = result.to_pandas(allow_truncated=True)
        print(df.describe())

        stats = client.statement(
            "SELECT customer, sum(total) AS spent FROM orders GROUP BY customer"
        ).to_polars()
        print(stats.sort("spent", descending=True).head(5))


if __name__ == "__main__":
    main()
