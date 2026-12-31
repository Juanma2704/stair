# Table API

Every route of the HTTP API.

## Base address

The Table API listens on `http://127.0.0.1:8080` unless you change it. In use, put it behind your own
HTTPS address. A project is called an `org` in paths:

```text
https://stair.example.com/v1/orgs/{org}/tables/{table}
```

## Sign requests

Send `Authorization: Bearer <token>`. See [API keys and tokens](/guides/api-keys) for which one.

```sh
curl -H "Authorization: Bearer $STAIR_TOKEN" $STAIR_URL/v1/orgs/$STAIR_ORG/tables
```

## Client libraries

Use the [TypeScript or Python client](/guides/client) where you can. They retry only what is safe to
send again, and split large inserts.

## Limits

| Limit | Default |
|---|---|
| Rows in one read | 1,000 |
| Size of one reply | 10 MiB |
| Rows in one write | 1,000 |
| Size of one body | 1 MiB |
| Values in one `in` filter | 500 |
| Address length | 8,192 bytes |
| SQL statement | 8,192 bytes |

The operator can [change them](/reference/configuration#table-api-limits). Limit request rates in the
proxy you put in front.

## Good practice

- Call the API from your server, never from a browser.
- Send `Idempotency-Key` with writes you may repeat.
- Follow the `Link` header to page through results.
- Read `hint` and `retryable` in an [error](#errors) before you retry.

## Routes

[Read and write rows](/guides/rows) explains the query language.

The **Who** column uses these levels:

- **open**: no token.
- **reader / writer**: an org token with at least that role, or a superadmin. Under
  `off`, anyone.
- **org admin**: an org `admin` token, a superadmin, or the admin token.
- **superadmin**: a principal listed in `STAIR_SUPERADMINS`. Org-creation routes also
  accept the admin token.
- **signed in**: any valid identity provider token.

## Health and sign-in

| Method and path | Who | Does |
|---|---|---|
| `GET /healthz` | open | Liveness. |
| `GET /v1/login-config` | open | The device-code endpoints and client id for `stair login`, when configured. |

## Rows

| Method and path | Who | Does |
|---|---|---|
| `GET /v1/orgs/{org}/tables` | reader | List tables. |
| `GET /v1/orgs/{org}/tables/{table}/describe` | reader | Columns, key, operators and what the table accepts. |
| `GET /v1/orgs/{org}/tables/{table}` | reader | Read rows. |
| `HEAD /v1/orgs/{org}/tables/{table}` | reader | Headers of a read, no body. |
| `POST /v1/orgs/{org}/tables/{table}` | writer | Insert or upsert. `201`, or `200` for a merge that inserted nothing and for a Lake table. |
| `PATCH /v1/orgs/{org}/tables/{table}` | writer | Update the filtered rows. `204`, or `200` with `return=representation`. |
| `DELETE /v1/orgs/{org}/tables/{table}` | writer | Delete the filtered rows. `204`, or `200` with `return=representation`. |
| `POST /v1/orgs/{org}/statements` | reader | Run one read-only SQL statement. |
| `GET /v1/orgs/{org}/functions` | reader | List functions. |
| `GET /v1/orgs/{org}/functions/{name}` | reader | Call a function read-only, arguments in the query. |
| `POST /v1/orgs/{org}/functions/{name}` | reader or writer | Call a function, arguments as a JSON object. A `volatile` function needs writer. |
| `GET /v1/orgs/{org}/whoami` | reader | The caller as the Table API sees it. |

### Request headers

| Header | Used on | Meaning |
|---|---|---|
| `Content-Type: application/json` | every body | Required. |
| `Prefer` | rows | `return=minimal\|representation`, `resolution=merge-duplicates\|ignore-duplicates`, `count=exact`. |
| `Idempotency-Key` | writes | Replays the first outcome for a repeated key. Not on Lake tables. |
| `Stair-Org` | routes without `{org}` | The org an org token is checked against. |
| `Stair-By` | org document writes | Recorded as who made the change. |

### Response headers

| Header | Meaning |
|---|---|
| `Content-Range` | Rows returned and, with `count=exact`, the total. |
| `Link: <…>; rel="next"` | The next page. |
| `Stair-Warning` | Codes for risky table properties, on `PATCH` and `DELETE`. |
| `Stair-Schema-Revision` | The table schema revision the request was checked against. |
| `Retry-After` | When a retry may succeed. |

## Files

Files need `STAIR_FILES=on` on the controller, `STAIR_AUTH_MODE=enforce`, and the
`STAIR_TABLE_API_FILES_S3_*` settings.

| Method and path | Who | Does |
|---|---|---|
| `GET /v1/orgs/{org}/files?prefix=&cursor=&order=&limit=` | reader | List files and folders. |
| `POST /v1/orgs/{org}/files/uploads` | writer | Start an upload: send `path`, `size`, `content_type`, `sha256`; get an `upload_id` and a presigned `url`. |
| `POST /v1/orgs/{org}/files/uploads/{upload_id}/register` | writer | Register the upload after the bytes are sent to the URL. |
| `GET /v1/orgs/{org}/files/download?path=&version=&expires_in=` | reader | A presigned download URL. |
| `DELETE /v1/orgs/{org}/files?path=` | writer | Delete a file. |


## Org documents

| Method and path | Who | Does |
|---|---|---|
| `GET /v1/org-document/schema` | signed in | The org document's JSON Schema. |
| `GET /v1/orgs/{org}/config` | writer | The stored document; its revision is in the `ETag`. |
| `PUT /v1/orgs/{org}/config` | org admin | Apply a document. Send `If-Match: <revision>`. |
| `PUT /v1/orgs/{org}/config` with `If-None-Match` | superadmin | Create the org with this document. |
| `POST /v1/orgs/{org}/plan` | org admin | Preview an apply. |
| `GET /v1/orgs/{org}/state` | org admin | Applied state, with table ids. |
| `GET /v1/orgs/{org}/usage?from=&to=&granularity=&unit=` | org admin | Metered usage rows `{unit, period_start, billed_month, value, flagged, closed}`. Times are RFC 3339; `granularity` is `hour`, `day` or `month`. Storage values are byte-hours. See [Usage](/guides/usage). |
| `POST /v1/orgs/{org}/datasets/{dataset}/tables` | org admin, or `creator` on the dataset or the org | Add one table in the `agent_*` dataset named in the path: `{"label", "table": <tables entry>, "dry_run"}`; leave out `table.dataset` or give the same name. A dry run (the default) answers the plan; with `"dry_run": false` and `Stair-By` it applies on the revision it read. Refused unless the plan is that one `create`. |
| `POST /v1/orgs/{org}/tables/{label}/retire` | org admin | Retire a table. Body names its `table_id`. |
| `POST /v1/orgs/{org}/tables/{label}/purge` | org admin | Delete a retired table's data. Body names its `table_id`. |
| `POST /v1/orgs/{org}/synced-tables/{name}/give-back` | org admin; no deploy key | [Give edits or rows of a synced table back](/guides/synced-tables#undo-edits) to its pipeline. `{"scope": "column" \| "edits" \| "rows", "column"?, "preview"?}`, with `Stair-By`. Answers `{"edits", "created", "deleted"}`. `404` for no such table, `409` when it is not synced or stays busy, `400` for a bad column or body. |
| `POST /v1/orgs/{org}/materialized-views/{name}/purge` | org admin; no deploy key | Delete a [retired view](/guides/pipelines#remove-a-view) and its access rows. No body. |
| `PUT /v1/orgs/{org}/app` | org admin; no deploy key | Record the app: `{"app": "shop", "production": false, "runtime": "service:shop-runtime"}`. `runtime` names the [key that scheduled functions run as](/guides/pipelines#whose-rights-a-run-has); `production` and `runtime` may be left out. |

`PUT /v1/orgs/{org}/config` and `POST /v1/orgs` take an optional `Idempotency-Key`, a UUID:
the deploy id. A key that is not a UUID answers `400`. A request with the key of a known deploy of
the same org and caller gets that deploy's result and is not compared with `If-Match`. When the
controller is lost during a deploy, these two routes and `POST .../datasets/{dataset}/tables` send
it again themselves, for at most twice `STAIR_APPLY_TIMEOUT_SECS` plus 60 s, so a request can
take that long. Every other org call is sent once.

## Schedules and runs

See [Schedules and pipelines](/guides/pipelines#watch-your-runs).
"Run reader" means an org admin, a superadmin, or a `writer` of the org. Under `STAIR_AUTH_MODE=enforce` the admin token and a deploy key are refused.

| Method and path | Who | Does |
|---|---|---|
| `GET /v1/orgs/{org}/schedules` | run reader | Schedules and pipelines: `name`, `kind`, `function` or `views`, `every` and `offset` or `on_change`, `next_time`, `skipped`, `waiting_for`, `last_run`. |
| `GET /v1/orgs/{org}/runs` | run reader | Runs, newest first. |
| `GET /v1/orgs/{org}/runs/{id}` | run reader | One run, with `args` for a function or `views` for a pipeline. |
| `POST /v1/orgs/{org}/runs/{id}/cancel` | run reader | Cancel a pending run. `204`; `409` when it is not pending; `404` when there is none. |

The run list takes `kind`, `status`, `function`, `pipeline`, `view`, `schedule`, `since`,
`until` (both on `due_at`), `limit` (default 100) and `offset`. A reply with more rows has
`Content-Range` and `Link` headers. A run has `id`, `kind`, `name`, `status`, `cause`
(`schedule`, `function`, `change`, `deploy` or `admin`), `caused_by`, `asked_by`, `attempts`,
`due_at`, `next_attempt_at`, `started_at`, `finished_at` and `error`. In one pipeline run,
each entry of `views` whose view fills [synced tables](/guides/synced-tables) has `syncs`: for
each, `table`, `status`, `tries`, `rows` and `error`.

## Orgs

An open-edition installation serves [one org](/concepts#one-project-per-installation):

- `POST /v1/orgs` and `GET /v1/orgs?organization=` answer `404`. The org is created by the first
  `PUT /v1/orgs/{org}/config` with `If-None-Match: *`.
- A plan or apply for any other org answers `409 instance_bound`.
- Every route for any other org, apart from the org document, retire, purge, app record, delete and
  destroy routes, answers `404`.
- With several orgs in its catalog, plan, apply, retire, purge and app record calls answer
  `409 instance_over_limit` (delete and destroy still work), and data, function and file routes
  answer `503 instance_over_limit`.
- Data routes answer `503 unavailable` when the Table API has had no answer from the controller
  about the served org for more than 60 seconds.

| Method and path | Who | Does |
|---|---|---|
| `GET /v1/instance` | signed in; a deploy key is refused; an org service token sends `Stair-Org` | `{"single_org": true, "org": "shop"}`, with `"org": null` before the first apply. |
| `GET /v1/orgs` | superadmin | List orgs. |
| `GET /v1/orgs?creator=me` | signed in, or a global service token that is a superadmin | The orgs the caller created and still belongs to: `{"orgs": […], "unavailable": […]}`. Superadmin rights do not add rows for a person. A global service token gets the orgs that service created. |
| `POST /v1/orgs` | signed in | Create an org: `{"name": "…", "organization": null}`. Answers `201` with `org_id` and `name`. |
| `GET /v1/orgs/{org}` | superadmin | One org. |
| `DELETE /v1/orgs/{org}` | org admin | Delete an org. |
| `POST /v1/orgs/{org}/destroy` | superadmin | Destroy an org and its data. |

## Database connection

Under `STAIR_AUTH_MODE=enforce`, for a person with the `admin` role or a superadmin. Deploy
keys and the admin token are refused. Replies hold a password and are `no-store`.

| Method and path | Who | Does |
|---|---|---|
| `GET /v1/orgs/{org}/database-login` | org admin, a person | The [connection string](/database/connect). |
| `POST /v1/orgs/{org}/database-login/password` | org admin, a person | A new password, and the new string. |

A ready reply is `{"state": "ready", "url": "…"}`, with `lake`, `waiting_rows` and `refused_rows`
when there is something to report. `lake` is `ready`, `no_address`, `no_extension` or
`no_collation`. Without a string it is `{"state": "none", "reason": "…"}`: `no_address`,
`not_enforced`, `open_database:<name>` (that database takes connections from every login),
`vendor_database:<name>` (the same, but the vendor owns it, so nobody can close it, and stair uses
it), `no_project_ref` (the public address is Supabase's shared pooler, and `STAIR_ORG_PG_HOST` is
not `db.<ref>.supabase.co`), `next_deploy`, or the step that failed.

## Service tokens

Only under `STAIR_AUTH_MODE=enforce`. The admin token is refused here. 

| Method and path | Who | Does |
|---|---|---|
| `POST /v1/orgs/{org}/service-tokens` | org admin | Mint: `{"name": "ci", "role": "writer"}`. The reply holds `id` and `token`, once. |
| `GET /v1/orgs/{org}/service-tokens` | org admin | `{"tokens": [{"id", "name"}]}`. |
| `DELETE /v1/orgs/{org}/service-tokens/{id}` | org admin | Revoke. |
| `POST /v1/service-tokens` | superadmin | Mint a global token: `{"name": "ops"}`. |
| `GET /v1/service-tokens` | superadmin | List global tokens. |
| `DELETE /v1/service-tokens/{id}` | superadmin | Revoke a global token. |

## Deploy keys

Only under `STAIR_AUTH_MODE=enforce`. See [Deploy keys](/guides/security#deploy-keys).

| Method and path | Who | Does |
|---|---|---|
| `POST /v1/orgs/{org}/deploy-keys` | org admin | Mint: `{"name": "web"}`. The token shows once. |
| `GET /v1/orgs/{org}/deploy-keys` | org admin | List them. |
| `DELETE /v1/orgs/{org}/deploy-keys/{id}` | org admin | Revoke one. |

## Execution log

| Method and path | Who | Does |
|---|---|---|
| `GET /v1/orgs/{org}/logs` | writer; `refused`, `read` and `write` entries need org admin | The [execution log](/guides/logs). |

## Errors

Every refusal has a JSON body with `code`, `message`, `details`, `hint`, `retryable`
and `retry_after_ms`. A `401` carries `WWW-Authenticate: Bearer`.
