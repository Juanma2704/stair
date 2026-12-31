"""AsyncClient: read three tables at once.

    python examples/async_reads.py
"""

import asyncio

from stair_sdk import AsyncClient


async def main() -> None:
    async with await AsyncClient.connect() as client:
        names = ["orders", "customers", "products"]
        results = await asyncio.gather(
            *(client.table(name).select().limit(10).execute() for name in names)
        )
        for name, result in zip(names, results):
            print(f"{name}: {len(result.rows)} rows, more: {result.has_more}")


if __name__ == "__main__":
    asyncio.run(main())
