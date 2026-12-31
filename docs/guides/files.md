# Files

Stair stores files in your S3 and gives each client a short-lived link to upload or download. File
bytes go straight to S3; Stair keeps the list.

## Turn files on

Files need sign-in to be on (`STAIR_AUTH_MODE=enforce`) and:

| Setting | Process |
|---|---|
| `STAIR_FILES=on` | controller |
| `STAIR_TABLE_API_FILES_S3_BUCKET` | Table API |
| `STAIR_TABLE_API_FILES_S3_REGION`, `…_ENDPOINT`, `…_PATH_STYLE` | Table API |

## From your code

::: code-group

```ts [TypeScript]
const info = await client.files.upload("reports/q3.pdf", pdfBytes, {
  contentType: "application/pdf",
});
const data = await client.files.download("reports/q3.pdf");
const page = await client.files.list("reports/", { limit: 100 });
await client.files.delete("reports/q3.pdf");
```

```python [Python]
info = client.files.upload("reports/q3.pdf", pdf_bytes, content_type="application/pdf")
data = client.files.download("reports/q3.pdf")
page = client.files.list("reports/", limit=100)
client.files.delete("reports/q3.pdf")
```

:::

The client checks the size and SHA-256 of each file with the server.

## Over HTTP

| Request | Does |
|---|---|
| `GET /v1/orgs/{org}/files?prefix=&cursor=&limit=` | List files and folders |
| `POST /v1/orgs/{org}/files/uploads` | Send `path`, `size`, `content_type` and `sha256`; get an `upload_id` and a `url` |
| `POST /v1/orgs/{org}/files/uploads/{upload_id}/register` | Call after you sent the bytes to the `url` |
| `GET /v1/orgs/{org}/files/download?path=` | Get a download link |
| `DELETE /v1/orgs/{org}/files?path=` | Delete a file |

A signed link gives access to anyone who has it until it expires. Do not log it.

Agents reach files through the MCP server's [`files` tools](/reference/mcp#files), which are off
until you turn them on.
