# stair-sdk

The Python SDK for stair: read and write tables, call functions, run statements and move
files. Python 3.10 or later.

## Install

```sh
pip install --pre stair-sdk
```

Optional extras: `stair-sdk[arrow]`, `stair-sdk[pandas]`, `stair-sdk[polars]`.

A wheel is published for one platform; on any other, `pip` builds from the source package,
which needs a Rust toolchain.

## Read

```python
from stair_sdk import Client

# Reads STAIR_URL, STAIR_TOKEN and STAIR_ORG.
with Client.connect() as client:
    result = client.table("orders").select().limit(10).execute()
    for row in result.rows:
        print(row)
```

`AsyncClient` offers the same calls with `await`.

## Look at the schema

```python
tables = client.tables()                        # the tables this token may read
orders = client.table("orders").describe()      # columns, key, operators
```

An app or LLM agent that only reads some tables should use an API key: see
`docs/guides/agent-apps.md`.

## Documentation

The guides live in the repository's `docs/guides/`, starting with `rows.md`.

License: Apache-2.0.
