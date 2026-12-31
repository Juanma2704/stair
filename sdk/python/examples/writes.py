"""Insert, upsert, update and delete rows, and handle a partial write.

    python examples/writes.py
"""

from stair_sdk import Client, ConflictError, PartialWriteError, StairError


def main() -> None:
    with Client.connect() as client:
        orders = client.table("orders")
        rows = [{"id": i, "customer": f"c{i % 7}", "total": i * 10.0} for i in range(1, 2501)]

        try:
            # Split into chunks the server accepts; each chunk commits on its own.
            orders.insert(rows).execute()
        except PartialWriteError as error:
            # Resend what failed or was never sent; check the unknown rows by reading them.
            ranges = [r for r, _ in error.failed] + list(error.not_sent)
            resend = [rows[i] for r in ranges for i in r]
            print(f"committed {error.committed}, unknown {error.unknown}, resending {len(resend)}")
            orders.insert(resend).execute()
        except ConflictError as error:
            print(f"conflict ({error.code}): {error.message}")

        orders.upsert([{"id": 1, "customer": "ana", "total": 99.5}], on_conflict=["id"]).execute()
        orders.update({"status": "shipped"}).in_("id", [1, 2, 3]).execute()
        orders.delete().lt("total", 20).execute()
        print("inserted, upserted, updated and deleted orders")

        try:
            client.table("no_such_table").select().execute()
        except StairError as error:
            print(f"{type(error).__name__}: {error.code}")


if __name__ == "__main__":
    main()
