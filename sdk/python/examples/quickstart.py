"""Connect, read a page of rows, page through a table and run a statement.

Run with STAIR_URL, STAIR_TOKEN and STAIR_ORG set:

    python examples/quickstart.py orders
"""

import sys

from stair_sdk import Client


def main(table: str) -> None:
    with Client.connect() as client:
        me = client.whoami()
        print(f"signed in as {me.principal} (role {me.role})")
        if client.server is not None:
            print(f"server {client.server.version}, max {client.server.limits.max_rows} rows a page")

        # One page, filtered and ordered. Each builder call returns a new builder.
        first = client.table(table).select().order("id", desc=True).limit(5).execute()
        for row in first.rows:
            print(row)

        # Every row, one page at a time.
        total, offset = 0, 0
        while True:
            page = client.table(table).select("id").order("id").limit(500).offset(offset).execute()
            total += len(page.rows)
            if not page.has_more:
                break
            offset += len(page.rows)
        print(f"{table} has {total} rows")

        # SQL with a named parameter.
        result = client.statement(f'SELECT count(*) AS n FROM "{table}" WHERE id > :min', {"min": 0})
        print("statement:", [c.name for c in result.columns], result.rows)


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "orders")
