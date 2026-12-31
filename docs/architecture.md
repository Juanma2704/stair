# Architecture

Stair is a backend made of a few parts around Postgres and Apache Iceberg. Your apps, your terminal
and your agents all reach it through one API.

## Use as much as you need

You can use Stair as a place for tables with an API, and nothing else. When you need more, the same
project takes functions, schedules, files, analytical tables and, in the
[enterprise edition](/enterprise/), copies to other databases.

## The parts

```text
   your app (SDK)      stair CLI                AI agent (MCP)
          \                    |                    /
           \                   |  HTTP + token     /
            v                  v                  v
        +--------------------------------------------+
        |                 Table API                  |   the only door
        +---------------------+----------------------+
                              |
                  +-----------v-----------+
                  |       Controller      |   plans and applies project documents
                  +-----------+-----------+
                              | tasks
                  +-----------v-----------+
                  |         Worker        |   moves data and runs scheduled work
                  +-----------------------+

   Postgres                 S3                       Iceberg REST catalog
   one database per project change log, files, data  analytical tables
```

`stair-server` can run the Table API, the controller and one worker in one process.

### Postgres

Each project has its own database and its own roles. Operational tables, synced tables and functions
live there. The controller keeps its own catalog in Postgres too.

### Table API

The one HTTP door to your data. It checks the token, decides what the caller may do and runs the
request against Postgres or the analytical tables. No client receives a database password.

### Controller

Keeps what every project should look like. When you apply a project document, it creates databases,
roles, tables, indexes and functions, and hands work to workers.

### Worker

Moves rows from the change log into analytical tables, captures changes, copies tables to other
places ([enterprise edition](/enterprise/)), runs scheduled functions and pipelines, and serves analytical reads.

### Console

A web app, in the [enterprise edition](/enterprise/), to see and change a project: tables, SQL, functions, pipelines, logs, usage and how to
connect.

### SDKs and CLI

TypeScript and Python clients for your code, `npx stair` to declare and deploy from TypeScript, and
the `stair` command line.

### MCP server

Lets an AI agent work through the same API, with the token you give it.

### S3 and Iceberg

Analytical tables are Apache Iceberg tables in your S3, listed in an Iceberg REST catalog. The change
log and your files are stored in S3 as well.

## Principles

- **One door.** Every rule about who may do what is checked at the API.
- **Plan, then apply.** You see a change before it happens.
- **Your data stays yours.** It is in Postgres and in open Iceberg files, on your own servers.

## Next

- [The Stair way to build](/guides/the-stair-way)
- [Self-hosting](/self-hosting/)
