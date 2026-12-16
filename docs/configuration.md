# Configuration reference

Exhaustive reference of every option: the JSON configuration of a source (key by key, with required/optional status and defaults), the `run_source` parameters, and the secret reference format.

Looking something up rather than reading through? [cookbook.md](cookbook.md) maps what a vendor's API does onto what to write, and carries a flat index of every key with its default. This page explains *why*; that one answers *which key*.

## Source overview

```json
{
  "name": "my_source",
  "base_url": "https://api.example.com/v1/items",
  "method": "GET",
  "params": {"status": "active"},
  "headers": {"Prefer": "transient"},
  "body": { ... },
  "body_format": "json",
  "template_paths": ["variables"],
  "auth": { ... },
  "pagination": { ... },
  "incremental": { ... },
  "errors": { ... },
  "target_schema": "bronze",
  "target_table": "my_source",
  "write": { ... },
  "batch_size": 50000,
  "retry": { ... },
  "timeout_seconds": 60
}
```

| Key | Type | Required | Default | Description |
|---|---|---|---|---|
| `name` | string | **yes** | — | Source identifier: the key of its `watermark`, of its `log_runs` rows and of its run lock. Unique to the source, and stable — a renamed source restarts from `initial_value`. |
| `base_url` | string | **yes** | — | Data endpoint URL. |
| `params` | object | no | `{}` | Fixed query params added to every request (e.g. filters). |
| `auth` | object | no | no auth | See [Auth](#auth). Absent or `{"type": "none"}` = unauthenticated requests. |
| `pagination` | object | no | single call | See [Pagination](#pagination). Absent or `{"type": "none"}` = one HTTP call. |
| `incremental` | object | no | disabled | See [Incremental](#incremental-watermark). |
| `target_schema` | string | **yes** | — | Destination schema for the data (schema-enabled lakehouse required). Letters/digits/underscore only. |
| `target_table` | string | **yes** | — | Destination table, written with `schema_mode=merge`. Letters/digits/underscore only. |
| `write` | object | no | append | How the target table is written: append, full overwrite, replacement of one window, or merge on a key. See [Write mode](#write-mode). |
| `fail_on_empty` | boolean | no | `false` | Fails the run when it loads no row — before the watermark moves. See [Incremental](#incremental-watermark). |
| `max_response_bytes` | integer | no | `104857600` (100 MiB) | Largest accepted body for one data response. See [Limits on a run](#limits-on-a-run). |
| `max_run_seconds` | number | no | none | Wall-clock limit for the whole run. See [Limits on a run](#limits-on-a-run). |
| `max_requests_per_second` | number | no | none | Spaces the requests of a run: at most that many start per second. See [Request rate](#request-rate). |
| `proxy` | string \| secret reference | no | none | Outgoing proxy for the data calls and the token calls. See [Proxy and certificates](#proxy-and-certificates). |
| `ca_bundle` | string | no | none | PEM file of the certificate authority to trust, for a proxy that inspects TLS. See [Proxy and certificates](#proxy-and-certificates). |
| `single_instance` | boolean | no | `false` | Refuses a second run of the same source while one is going. See [One run at a time](#one-run-at-a-time). |
| `lock_ttl_seconds` | number | no | `21600` (6 h) | How long the lock of a run that died lasts. Only with `single_instance`. |
| `allow_literal_secrets` | boolean | no | `false` | Accepts a literal string where a secret is expected (`auth.token`, `auth.client_secret`, a credential header…). Refused by default — see [Secret references](#secret-references). For a throwaway local test only. |
| `allow_insecure_http` | boolean | no | `false` | Accepts a `base_url` or `token_url` in plain `http://`. Refused by default except towards `localhost`. For a trusted internal network only. |
| `batch_size` | integer | no | `50000` | Rows buffered before each Delta write. Bounds the memory of a run. See [Batched writes](#batched-writes). |
| `retry` | object | no | see [Retry](#retry) | HTTP retry policy. |
| `timeout_seconds` | number | no | `60` | Timeout of each data HTTP request. |
| `method` | string | no | `GET` | HTTP method of the data calls: `GET`, `POST`, `PUT`, `PATCH`. |
| `body` | object | no | `{}` | Request body sent on every data call. Requires a non-`GET` `method`, unless `allow_body_on_get` says otherwise. |
| `allow_body_on_get` | boolean | no | `false` | Lets a `GET` carry a body. See [A body on a GET](#a-body-on-a-get). |
| `persist_cookies` | boolean | no | `true` | `false` makes the run ignore every cookie the API sets. See [A session without cookies](#a-session-without-cookies). |
| `body_format` | string | no | `json` | `json` or `form` encoding of `body`. |
| `headers` | object | no | `{}` | Fixed HTTP headers added to every data call (literal strings only). Auth headers always win over these. For a credential, use `auth`: a header whose name looks like a credential (`Authorization`, `X-API-Key`, anything containing `token`, `secret`, `password`…) holding a literal is refused. |
| `errors` | object | no | disabled | Application-error envelope of APIs that report failures inside a successful HTTP response. See [Application errors in a 200](#application-errors-in-a-200). |
| `template_paths` | array | no | whole body | Restricts `{placeholder}` substitution to these dotted paths of `body`. See [Body templating](#body-templating). |

**Configuration is validated strictly**: an unknown key raises a `ConfigError` (with a "did you mean…" suggestion) instead of being ignored. This is deliberate — a typo on an optional key such as `pagintaion` used to silently disable pagination, producing a run reported as `success` with most of the data missing. Validate ahead of a long batch with:

```python
from flume_lib import validate_config, ConfigError

for source in sources:
    try:
        validate_config(source)
    except ConfigError as exc:
        print(f"{source.get('name')}: {exc}")
```

### POST endpoints

Search and reporting APIs often require a POST with a JSON payload. Set `method` and `body`; use `pagination.params_in` to say whether pagination and incremental params belong in the query string (default) or inside the payload:

```json
{
  "name": "search_results",
  "base_url": "https://api.example.com/v1/search",
  "method": "POST",
  "body": {"query": "status:active", "fields": ["id", "updated_at"]},
  "pagination": {"type": "offset", "limit": 200, "params_in": "body"},
  "target_schema": "bronze",
  "target_table": "search_results"
}
```

With `"params_in": "body"` the request payload for the second page is `{"query": …, "fields": …, "limit": 200, "offset": 200}`. With the default `"query"`, `body` stays constant and the pagination params go to the query string.

When the API expects those params nested rather than at the root, `pagination.params_path` says where to put them — GraphQL wants the page size and cursor **inside** `variables`, not at the root beside `query`:

```json
{
  "method": "POST",
  "body": {"query": "query($first: Int!, $after: String) { … }", "variables": {}},
  "pagination": {"type": "cursor", "params_in": "body", "params_path": "variables", "…": "…"}
}
```

The branch is created if `body` does not already carry it. A `params_path` that traverses something other than an object in `body` is rejected by validation.

### Static headers

Some APIs require a header that is not authentication. `headers` adds fixed headers to every data call:

```json
{
  "name": "customers",
  "base_url": "https://api.example.com/services/rest/query/v1/sql",
  "headers": {"Prefer": "transient"},
  "method": "POST",
  "body": {"q": "SELECT id FROM customer"},
  "target_schema": "bronze",
  "target_table": "customers"
}
```

Values must be literal strings. A secret reference (`{"env_var": …}`) is rejected by validation: credentials belong in `auth`, which also keeps them out of the config file. Headers produced by `auth` are applied last and cannot be overridden from `headers`.

### Body templating

Some APIs carry their filter inside the request body rather than in a query param — an SQL-over-REST endpoint is the canonical case. Any string in `body` (or `params`) may contain `{placeholder}` markers, substituted at run start:

```json
{
  "method": "POST",
  "body": {"q": "SELECT id, updated FROM t WHERE updated >= '{watermark}' ORDER BY id"},
  "incremental": {
    "enabled": true,
    "field": "updated",
    "inject": "body_template",
    "initial_value": "1970-01-01 00:00:00",
    "value_format": "iso_datetime"
  }
}
```

Rules:

- Only known placeholders are substituted. A `{name}` with no matching variable fails the run — same reasoning as strict config validation: a typo must not reach the API silently.
- When no variable is in play (no `inject: "body_template"`), strings are left untouched, braces included.
- Interpolated values are checked: a value containing `'`, `"`, `;`, `--`, `/*`, a backslash or a newline is rejected, so a value can never change the structure of the query it lands in.
- **An explicit `value_format` is required** with `inject: "body_template"`. Character filtering only protects a placeholder that sits inside quotes; a bare one (`WHERE id > {last_id}`) would happily accept `0 OR 1=1`, which contains no forbidden character. Declaring `numeric`, `iso_date` or `iso_datetime` closes that — and a legitimate watermark is always a number or a date.

#### Restricting the templating to part of the body

A body that already uses braces for its own syntax cannot be scanned wholesale: a compact GraphQL query (`{orders{edges{node{id}}}}`) contains `{id}`, which is indistinguishable from a placeholder and fails the run. `template_paths` lists the dotted paths of `body` that carry placeholders; everything else is sent verbatim.

```json
{
  "method": "POST",
  "body": {
    "query": "query($q: String) { orders(query: $q) { … } }",
    "variables": {"q": "updated_at:>'{watermark}'"}
  },
  "template_paths": ["variables"]
}
```

A path listed here must exist in `body` — a typo is a `ConfigError`, not a silently un-templated branch.

### Application errors in a 200

Some APIs — every GraphQL endpoint, and a few SOAP-descended REST ones — report failures inside a successful HTTP response. `errors` declares that envelope so those responses fail the run instead of passing for data:

```json
{
  "errors": {
    "path": "errors",
    "code_field": "extensions.code",
    "message_field": "message",
    "retryable_codes": ["THROTTLED"]
  }
}
```

| Key | Default | Description |
|---|---|---|
| `path` | `errors` | Dotted path to the error list (or single error object). Absent or empty ⇒ the response is fine. |
| `code_field` | `extensions.code` | Dotted path, inside one error, to its machine-readable code. |
| `message_field` | `message` | Dotted path, inside one error, to its human-readable message. |
| `retryable_codes` | `[]` | Codes that mean "transient": the request is replayed under the `retry` policy instead of failing the run. |

The defaults follow the GraphQL specification (`errors[].message`, `errors[].extensions`), so a GraphQL source usually only needs `path` and `retryable_codes`. `path` may also resolve to a single error object rather than a list; it is then treated as one error.

Scope and timing:

- **Data calls only.** The token calls of `oauth2_client_credentials` and `token_endpoint` are not covered — they have their own error handling, driven by the HTTP status.
- **Checked on every page**, before the records are extracted. An error on page 7 of 12 fails the run. Pages already read are written in batches of `batch_size` (see [Batched writes](#batched-writes)), so a source smaller than one batch writes nothing, and a larger one leaves its earlier batches in the table.
- **Exercised by `dry_run=True`**, like the rest of the request path — a missing scope surfaces without writing anything.

Without this block, two things go wrong. A **partial** failure — valid `data` next to an `errors` entry, e.g. one field refused by a missing scope — is reported `success` while quietly missing part of what was asked for. A **total** failure surfaces only as a pagination error ("Impossible de localiser les enregistrements"), which says nothing about the actual cause. The API's own message is what ends up in `log_runs`, truncated to 500 characters over at most 3 errors — an error message quoting the whole query would otherwise be stored page after page.

`retryable_codes` is also how throttling is caught on APIs that announce it in the body rather than with a 429 (cost-based limiters commonly do exactly that). A `Retry-After` header on such a response is still honored.

## GraphQL endpoints

GraphQL needs no dedicated source type: it is a POST of a JSON body to a single URL. Five generic options do the work, and this section puts them together. The worked example below is a commerce admin API, but nothing in it is specific to one vendor — every connection built on the `edges`/`node` convention has the same shape.

| GraphQL concept | Option that covers it |
|---|---|
| Single endpoint, POST, `{query, variables}` | `base_url` + `method: "POST"` + `body` |
| Records under `data.<connection>.edges` | `pagination.items_field` (dotted path) |
| Each record wrapped in `{cursor, node}` | `pagination.record_field: "node"` |
| `first` / `after` belong in `variables` | `pagination.params_in: "body"` + `params_path: "variables"` |
| `pageInfo.hasNextPage` / `endCursor` | `pagination.type: "cursor"` + `has_more_field` / `cursor_field` |
| Braces in the query vs. `{placeholder}` | `template_paths` |
| Errors returned with HTTP 200 | `errors` |
| Cost-based throttling in the body | `errors.retryable_codes: ["THROTTLED"]` |

### Full source

```json
{
  "name": "commerce_orders",
  "base_url": "https://api.example.com/admin/2026-07/graphql.json",
  "method": "POST",
  "auth": {
    "type": "api_key_header",
    "header_name": "X-Api-Access-Token",
    "key": {"keyvault_url": "https://kv.vault.azure.net", "secret_name": "graphql-admin-token"}
  },
  "body": {
    "query": "query Orders($first: Int!, $after: String, $q: String) { orders(first: $first, after: $after, query: $q, sortKey: UPDATED_AT) { edges { node { id name updatedAt } } pageInfo { hasNextPage endCursor } } }",
    "variables": {"q": "updated_at:>'{watermark}'"}
  },
  "template_paths": ["variables"],
  "pagination": {
    "type": "cursor",
    "items_field": "data.orders.edges",
    "record_field": "node",
    "cursor_field": "data.orders.pageInfo.endCursor",
    "has_more_field": "data.orders.pageInfo.hasNextPage",
    "cursor_param": "after",
    "limit": 250,
    "limit_param": "first",
    "params_in": "body",
    "params_path": "variables"
  },
  "incremental": {
    "enabled": true,
    "field": "updatedAt",
    "inject": "body_template",
    "initial_value": "1970-01-01T00:00:00Z",
    "value_format": "iso_datetime"
  },
  "errors": {"path": "errors", "retryable_codes": ["THROTTLED"]},
  "retry": {"max_attempts": 6, "backoff_multiplier": 2},
  "target_schema": "commerce",
  "target_table": "orders"
}
```

The request bodies this produces:

```jsonc
// first page — no cursor yet
{"query": "query Orders(…) {…}", "variables": {"q": "updated_at:>'1970-01-01T00:00:00Z'", "first": 250}}
// second page
{"query": "query Orders(…) {…}", "variables": {"q": "updated_at:>'1970-01-01T00:00:00Z'", "first": 250, "after": "eyJsYXN0X2lkIjo…"}}
```

### Writing the query

- **Declare the variables the pagination injects.** `$first` and `$after` are merged into `variables` at request time, so the query must declare them — but the library never edits the query text. `$first: Int!` is safe because a `limit` is sent on every call; `$after` must stay nullable (`String`), since the first request goes without it.
- **Sort on the watermark field** (`sortKey: UPDATED_AT` here). Not required, but it makes a failed run resumable at roughly the right place.
- **Keep the filter in a variable**, not inlined in the query text. That is what makes `template_paths: ["variables"]` sufficient, and it keeps the interpolated watermark under the `value_format` check.
- **Braces**: with `template_paths` set, the query text is never scanned for placeholders and may be written in any style. Without it, a compact `{id}` would fail the run.

### Nested selections in Delta

A GraphQL selection is a tree; a Delta table is flat. Objects and lists (`customer { id email }`, `lineItems { edges { … } }`) are serialized to **one JSON string column each**, named after the field. Scalars become typed columns. Two consequences:

- Query them downstream with the JSON functions of whatever reads the table; the library does not flatten.
- To get real columns, ask for scalars in the query (`customer { id }` → still one JSON column, but a shallow one), or split the connection into its own source.

How scalars themselves are typed: [Column types in Delta](#column-types-in-delta).

### Common failure modes

| Symptom | Cause |
|---|---|
| `Unable to locate the records in the response; set 'items_field'…` | `items_field` missing on a GraphQL source — `data` is an object, so the default probing finds nothing. |
| `Field 'data.x.edges': expected a list, got NoneType` | The connection returned `null` — usually an error in the response the `errors` block would have named. Add it. |
| `placeholder '{id}' has no matching variable` | The query text is being scanned for placeholders: add `template_paths`. |
| `Field 'node' missing from a record` | `record_field` set on a connection that is not edge-wrapped (some APIs expose `nodes` directly — then drop `record_field` and point `items_field` at `nodes`). |
| Run `success` with fewer rows than expected | An `errors` entry alongside valid `data`, with no `errors` block declared. |
| `THROTTLED` even after retries | The cost limiter, not the request rate: lower `limit`, or ask for fewer fields. |

Working notebook, auth to Delta: [examples/graphql_cursor_api.py](../examples/graphql_cursor_api.py).

## `run_source` parameters

```python
run_source(config, lakehouse_tables_path=..., storage_options=..., log_schema=..., dry_run=False,
           on_progress=None)
```

| Parameter | Type | Default | Description |
|---|---|---|---|
| `config` | dict | — | One entry of the configuration JSON (see above). |
| `lakehouse_tables_path` | str | `/lakehouse/default/Tables` | Tables root. In Fabric, the default is automatically resolved to the OneLake ABFSS URI of the default lakehouse — using that lakehouse's workspace, which is not always the notebook's. Can be an explicit `abfss://...` URI to target another lakehouse. |
| `storage_options` | dict \| None | `None` | Passed through to delta-rs. If absent with an `abfss://` URI, a storage bearer token is obtained via `notebookutils`. |
| `log_schema` | str | `flume` | Schema of the technical tables `watermark` and `log_runs`. |
| `dry_run` | bool | `False` | See [Dry run](#dry-run). |
| `on_progress` | callable \| None | `None` | `on_progress(pages, rows)`, called after each page. See [Following a run](#following-a-run). |

Returns a `RunResult` with `source_name`, `status` (`success`/`failed`), `rows_loaded`, `error_message` (None on success), `start_ts`, `end_ts` (ISO 8601 UTC), `run_id` (UUID), `warnings`, and `sample` (dry run only). **Never raises.**

| Field | Set when | Content |
|---|---|---|
| `watermark_before` | `incremental.enabled` | Where the run started: the stored watermark, or `initial_value` on a first run (text). |
| `watermark_after` | `incremental.enabled` | Where the next run will start. **Equal to `watermark_before` means the run did not advance the source**, whatever `rows_loaded` says. After a failed run it is the last watermark actually committed. |
| `window_end` | `incremental.window` | The upper bound the request carried (`window.upper_value`). |
| `rows_inserted`, `rows_updated` | `write.mode: "merge"` | Rows the merge added and rows it updated. `rows_loaded` stays "rows processed" — before in-batch de-duplication. |
| `pages` | always | Data responses received, the last (empty) one included. |
| `retries` | always | Requests replayed: network error, `429`, `5xx`, a retryable application error, the replay that follows a token renewal. |
| `token_renewals` | always | Tokens obtained again after the first — anticipated by `expires_in`, or after a `401`. Always 0 for a static credential. |
| `duration_seconds` | always | Wall-clock duration of the run, measured on a monotonic clock. |

The same functions are importable beside `run_source`: `read_watermark`, `write_watermark`, `reset_watermark`, `resolve_lakehouse_tables_path` and `run_source_windows` (see [Reading the source by window](#reading-the-source-by-window)).

All four parameters worked through, with the cases each one exists for: [examples/run_options.py](../examples/run_options.py).

### Following a run

A run that takes an hour used to give no sign of life until its last line. `on_progress` is called after every page with the number of pages received and rows read so far:

```python
def show(pages, rows):
    if pages % 50 == 0:
        print(f"{pages} pages, {rows} rows")

result = run_source(config, on_progress=show)
```

`rows` counts what the source has given, not what is in the table: rows wait in a buffer until `batch_size` is reached, and `RunResult.rows_loaded` stays the count of rows actually written. The callback also runs in a dry run, and `run_source_windows` passes it to every window (the counters start again at zero for each one).

It cannot fail the run. If it raises, it is dropped for the rest of the run and `warnings` says so once, without quoting the exception; a `KeyboardInterrupt` raised from it is the exception to that rule, since it is how a notebook is stopped. Keep it short — it runs between two pages, on the thread that reads them.

Everything a run reports is also written to `log_runs`, see [Technical tables](#technical-tables).

### Dry run

`run_source(config, dry_run=True)` validates the configuration, **really calls the API** — so credentials, pagination and the response shape are all exercised — counts the rows, and writes nothing: no data, no watermark advance, no `log_runs` entry. The first few records are returned raw (without lineage columns) in `RunResult.sample`.

```python
result = run_source(config, dry_run=True)
print(result.status, result.rows_loaded, result.error_message)
print(result.sample)
```

Rows are counted as they stream, never accumulated, so a dry run is safe on a source of any size. Note that it does not exercise the write path: schema conflicts on the target table only surface on a real run.

### Lineage columns

Every written row carries two extra columns:

| Column | Content |
|---|---|
| `_flume_run_id` | UUID of the run — same value as `RunResult.run_id` and the matching `log_runs` row. |
| `_flume_ingested_at` | ISO 8601 UTC timestamp of the write. |

They make it possible to trace a row back to the run that produced it, de-duplicate after a partial retry, or isolate the rows of a bad run. The `_flume_` prefix avoids collisions with API fields.

### Limits on a run

Two bounds, because `requests`' `timeout` is neither.

- **`max_response_bytes`** (default 100 MiB) caps the body of **one data response**. The body is read as a stream: a `Content-Length` above the cap is refused before a byte is read, and a body without one is cut off as soon as it passes the cap — the library no longer loads whatever the server decides to send. The decompressed size counts, so a compressed bomb is stopped too. A page is a few megabytes, so the default only ever trips on an API that does not paginate; lower it to what your largest page needs. The body of a `4xx` is read the same way: only its first 16 KiB, of which the message keeps 500 characters.
- **`max_requests_per_second`** (default: none) is a ceiling on the rate of a run, see [Request rate](#request-rate).
- **`max_run_seconds`** (default: none) is a wall-clock limit for the run. `timeout_seconds` bounds the silence **between two bytes**, not the total: a server that sends one byte every 50 seconds keeps a request open for as long as it likes. The deadline is checked before every request (retries included) and after every chunk read, so it also stops such a drip. It does not interrupt a request in flight beyond that: a run can overrun by one chunk read or one backoff wait. The failure is an ordinary failed run — batches already written stay, and with `checkpoint` the next run resumes.

Both apply to **data calls**. The token calls keep their own `timeout_seconds` and read their (small) body whole.

### One run at a time

Two runs of the same source at once — a notebook relaunched by hand while the pipeline is still going — load the same window twice (in `append`, every row is duplicated) or start from a watermark the other is about to pass. `"single_instance": true` makes the second one fail at once with `RunLockedError`, naming the run that holds the source, before it reads the watermark or sends a request.

It is an **advisory** lock, held in a technical table `run_locks` beside `watermark` and `log_runs`. Delta-rs offers no conditional create, so the lock is taken in two steps: read the active locks, write its own row, then read again — and if another lock is visible, withdraw and refuse. Two runs cannot both get through; two runs starting in the same instant may **both be refused**, and one of them has to be started again. A wrong refusal costs a rerun, a wrong admission costs duplicated data.

- It only holds if **every** run of the source asks for it. A run without the option ignores the lock.
- It expires: a run that dies (killed kernel, lost machine) frees nothing, so the lock lives `lock_ttl_seconds` (default 6 hours) and is then ignored. Set it longer than your longest run; validation requires it to exceed `max_run_seconds` when both are set. A run that outlasts its lock is no longer protected.
- The lock is released in every case — success, failure, interruption. If the release itself fails, the run says so in `warnings`; the lock then expires on its own.
- A dry run takes no lock.
- The lock costs a handful of small Delta commits per run (compact them with `compact_technical_tables`, below): turn it on for the sources where an overlap would do damage.

`RunLockedError` is raised **inside** `run_source`'s catch-all like every other error: the result is `failed` with the message `RunLockedError: …`, and the refusal is logged in `log_runs`.

### Keeping the technical tables small

`watermark`, `log_runs` and `run_locks` receive one row per run, appended: a Parquet file of a few bytes and one more commit each time. After a few thousand runs the Delta log is slow to replay and the folder holds as many small files — which slows **every** run, since each reads the watermark. `watermark` also keeps rows nobody reads: only the latest per source counts.

```python
from flume_lib import compact_technical_tables

compact_technical_tables()                      # defaults: the run_source ones
compact_technical_tables(vacuum=True)           # also delete unused files
```

It prunes `watermark` to the latest row of each source (the current watermark is unchanged, its history of advances is gone), deletes `run_locks` rows expired for more than a day, merges the small files of all three tables, and never deletes from `log_runs`, which is the history of the runs. It returns, per table, `rows_pruned`, `files_removed` and `files_added` (and `files_vacuumed` with `vacuum=True`, which stops time travel beyond seven days). Run it **between runs**, once a week is plenty: it is not meant to execute while a run writes the same tables.

### Interrupted runs

A notebook cancelled mid-run (`KeyboardInterrupt`, `SystemExit`) used to leave written batches — and, with `checkpoint`, an advanced watermark — without any trace in `log_runs`. The run is now recorded as `failed` (`KeyboardInterrupt: run interrupted before completion`, `rows_loaded` being what had really been written), the session is closed, and the interruption is **raised again** to the caller: `run_source` still returns instead of raising for every ordinary error, but it never swallows a request to stop. A dry run raises without logging. Two runs of the same source at the same time are not detected unless the source sets `single_instance` — see [One run at a time](#one-run-at-a-time).

### Unresolved lakehouse path

If `lakehouse_tables_path` still starts with `/lakehouse/default/` after resolution — outside Fabric, or in a notebook whose context does not expose the default lakehouse — the run adds a warning to `RunResult.warnings`: the local mount cannot take the Delta commit, and the writes usually fail with `os error 1`. Pass the `abfss://` URI explicitly.

## Secret references

Wherever a value is marked *secret ref*, three forms are accepted:

| Form | Example | Usage |
|---|---|---|
| Environment variable | `{"env_var": "MY_TOKEN"}` | Value injected before the call (os.environ). |
| Azure Key Vault | `{"keyvault_url": "https://mykv.vault.azure.net", "secret_name": "my-secret"}` | Resolved via `notebookutils.credentials.getSecret` in Fabric (notebook identity — *Get* permission on secrets required), or `azure-identity`/`DefaultAzureCredential` outside Fabric (`pip install flume-lib[azure]`). |
| Literal | `"value"` | **Non-sensitive values only** (public username, `grant_type`, scope…). **Refused for a secret field** — see below. |

Resolved values are automatically stripped of leading/trailing whitespace and newlines (a classic source of opaque 401s).

Legacy form still supported: `token_env_var`, `key_env_var`, `username_env_var`, `password_env_var` (equivalent to `{"env_var": ...}` on the matching key).

### Literal secrets are refused

Validation rejects a literal string in a field that holds a secret, because a configuration file is read, copied and committed far more freely than a vault:

| Auth type | Fields that must be references |
|---|---|
| `bearer_token` | `token` |
| `api_key_header` | `key` |
| `basic` | `password` |
| `oauth2_client_credentials` | `client_secret` |
| `oauth1` | `consumer_secret`, `token`, `token_secret` |
| `token_endpoint` | any `body` or `headers` entry whose name contains `secret`, `passw`, `token`, `api-key`, `credential`, `authorization` or `signature` |

Public identifiers (`client_id`, `username`, `consumer_key`, a `grant_type`) may stay literal. The error names the field and never repeats the value. `"allow_literal_secrets": true` (top level) lifts the check — for a throwaway test against a local mock, not for a source that runs on a schedule.

### Which URLs are accepted

`base_url` and `auth.token_url` must be absolute `http(s)` URLs **without credentials**: `https://user:password@host/…` is refused, because a password in a URL ends up in logs and error messages — declare it under `auth`. Plain `http://` is refused as well, since the token and the data would cross the network in clear text; `localhost`, `127.0.0.1`, `[::1]` and `*.localhost` are exempt, and `"allow_insecure_http": true` accepts a trusted internal network.

### What the library does with a secret it has resolved

Every value resolved from an environment variable or Key Vault, and every token obtained from an IdP, is remembered for the duration of the process. Before a message leaves the library — `RunResult.error_message`, `RunResult.warnings`, and the row written to `log_runs` — those values are replaced by `<redacted>`, in their raw and percent-encoded forms. This catches what no rule on the shape of a message can: an API that echoes a credential back in an error body, or a secret sitting in a URL path. Values shorter than 6 characters are not masked (they would mangle ordinary words). The message is then capped at 2 000 characters. See [docs/security.md](security.md#secrets).

## Auth

The type is selected by `auth.type`. The token of `oauth2_client_credentials` and `token_endpoint` is obtained at the start of the run and renewed during it when needed — see [Token expiry on long runs](#token-expiry-on-long-runs).

All of them side by side in one runnable notebook, with a probe loop that checks credentials without writing anything: [examples/rest_api_auth_variants.py](../examples/rest_api_auth_variants.py).

### Token expiry on long runs

The token of an `oauth2_client_credentials` or `token_endpoint` auth expires — 60 minutes is common. A run longer than that used to see its last pages answered with 401, a status that is never retried: the whole run failed. Both types are now renewed mid-run, in two ways.

**Proactively**, when the token endpoint announces a lifetime: `expires_in` for `oauth2_client_credentials` (standard OAuth2, read automatically), or the path declared in `expires_in_json_path` for `token_endpoint`. The token is renewed shortly before the announced expiry, so the API never sees an expired credential: 10 % of the lifetime ahead, at most 60 seconds (a 3 600 s token is renewed after 3 540 s, a 30 s token after 27 s). A fixed 60-second margin used to declare a token of 30 seconds expired on arrival and call the endpoint again before every request. A lifetime of zero or less is unreadable and treated as absent.

**Reactively**, on a 401, for endpoints that announce nothing. The token is renewed and the page replayed immediately, without backoff — nothing is saturated, the credential was simply stale. This happens **once per page**: if a freshly issued token is refused again, the run fails with the 401, because that is no longer an expiry and replaying would only delay the diagnosis.

The other types carry a static credential (`bearer_token`, `api_key_header`, `basic`) or sign each request individually (`oauth1`). They are never renewed: a 401 there is a configuration error, and it fails immediately.

Renewal costs one extra token call, and only when needed. It is bounded by `retry.max_attempts` like every other retry cause.

### `bearer_token` — static token

| Key | Required | Default | Description |
|---|---|---|---|
| `token` | **yes** | — | Secret ref of the token. |
| `header_name` | no | `Authorization` | Header carrying the token. |
| `value_prefix` | no | `Bearer ` (with a space) | Prefix before the token. `""` to send the raw token. |

```json
{"type": "bearer_token", "token": {"keyvault_url": "https://kv.vault.azure.net", "secret_name": "api-token"}}
```

Custom header (API expecting the raw token in a specific header):

```json
{"type": "bearer_token", "token": {"env_var": "TOKEN"}, "header_name": "X-Access-Token", "value_prefix": ""}
```

### `api_key_header` — API key in a header

| Key | Required | Default | Description |
|---|---|---|---|
| `key` | **yes** | — | Secret ref of the key. |
| `header_name` | no | `X-API-Key` | Header carrying the key (e.g. `Ocp-Apim-Subscription-Key`). |

```json
{"type": "api_key_header", "key": {"env_var": "MY_KEY"}, "header_name": "Ocp-Apim-Subscription-Key"}
```

### `basic` — HTTP Basic

| Key | Required | Default | Description |
|---|---|---|---|
| `username` | **yes** | — | Secret ref (or literal if non-sensitive). |
| `password` | **yes** | — | Secret ref. |

```json
{"type": "basic", "username": "svc_flume", "password": {"keyvault_url": "https://kv.vault.azure.net", "secret_name": "pwd"}}
```

### `oauth2_client_credentials` — standard OAuth2 flow (including Entra ID service principals)

Sends `grant_type=client_credentials` (+ `scope` if provided) **form-encoded** to the `token_url`, and expects the token under the `access_token` key of the JSON response. If your endpoint deviates from this standard (different key name, JSON body…), use `token_endpoint` instead.

| Key | Required | Default | Description |
|---|---|---|---|
| `token_url` | yes, unless `tenant_id` | — | IdP token endpoint URL. `https://`, no embedded credentials — see [Which URLs are accepted](#which-urls-are-accepted). |
| `tenant_id` | yes, unless `token_url` | — | Entra ID shortcut: derives `token_url = https://login.microsoftonline.com/{tenant_id}/oauth2/v2.0/token`. |
| `client_id` | **yes** | — | Secret ref (or literal — an Entra app id is not a secret). |
| `client_secret` | **yes** | — | Secret ref. |
| `client_auth` | no | `body` | Where the client credentials travel: `body` (form fields, what Entra ID expects) or `basic` (`Authorization: Basic base64(id:secret)`, what Cisco Umbrella and others require). See below. |
| `urlencode_credentials` | no | `false` | With `client_auth: "basic"` only. Form-urlencodes the id and the secret before the Base64, as RFC 6749 §2.3.1 specifies. Needed when the secret contains `:`, `+`, `%` or a space and the IdP follows the RFC; **off by default** because some IdPs read the header without decoding it, and turning it on would break a configuration that works. Try it on a 401 with such a secret. |
| `scope` | no | absent | E.g. `https://graph.microsoft.com/.default` (Entra) or a proprietary scope. |
| `timeout_seconds` | no | `30` | Token call timeout. |

**`client_auth` is the setting to check first on a 401 from the token call.** RFC 6749 §2.3.1 defines two ways to present the client credentials — in the form body, or in an HTTP Basic header — and recommends the second; vendors pick one and rarely say which in prose, the answer usually hiding in a `curl --user '<key>:<secret>'` in their quickstart. An IdP expecting `basic` and receiving `body` sees no credentials at all, so it answers **401 — indistinguishable from a wrong secret**. With `basic`, the credentials go in the header and the body carries only `grant_type` (and `scope`): they are never sent twice.

Service principal against a Microsoft API:

```json
{
  "type": "oauth2_client_credentials",
  "tenant_id": "00000000-0000-0000-0000-000000000000",
  "client_id": "11111111-1111-1111-1111-111111111111",
  "client_secret": {"keyvault_url": "https://kv.vault.azure.net", "secret_name": "sp-secret"},
  "scope": "https://graph.microsoft.com/.default"
}
```

Cisco Umbrella — the `client_secret_basic` variant, with a one-hour token:

```json
{
  "type": "oauth2_client_credentials",
  "token_url": "https://api.umbrella.com/auth/v2/token",
  "client_auth": "basic",
  "client_id": {"keyvault_url": "https://kv.vault.azure.net", "secret_name": "umbrella-key"},
  "client_secret": {"keyvault_url": "https://kv.vault.azure.net", "secret_name": "umbrella-secret"}
}
```

Umbrella answers `expires_in: 3600`, which the provider reads on its own — the token is renewed 60 seconds before expiry (10 % of the lifetime, at most 60 s), so a backfill longer than an hour does not break. Cisco Secure Access is the same block against `https://api.sse.cisco.com/auth/v2/token`.

Non-Microsoft IdP with a proprietary scope:

```json
{
  "type": "oauth2_client_credentials",
  "token_url": "https://auth.example.com/token",
  "client_id": {"keyvault_url": "https://kv.vault.azure.net", "secret_name": "cid"},
  "client_secret": {"keyvault_url": "https://kv.vault.azure.net", "secret_name": "csecret"},
  "scope": "monitoring"
}
```

### `token_endpoint` — arbitrary login call

For any API where the token comes from a non-standard preliminary call: login/password POST, JSON body, token nested in the response, custom output header…

| Key | Required | Default | Description |
|---|---|---|---|
| `token_url` | **yes** | — | URL of the token-obtaining call. |
| `method` | no | `POST` | HTTP method. With `GET`, the `body` goes to query params — **secret refs are rejected in that case** (they would leak into server/proxy logs); use `POST`. |
| `body` | no | `{}` | Key → value dict; each value is a literal **or** a secret ref, mixed freely. |
| `body_format` | no | `json` | `json` (JSON body) or `form` (form-encoded). |
| `headers` | no | `{}` | Headers of the token call; same rules as `body`. |
| `token_json_path` | no | `access_token` | Dotted path of the token in the JSON response (e.g. `data.token`, `result.auth.jwt`). |
| `expires_in_json_path` | no | — | Dotted path of the token lifetime, in seconds, in the same response. Enables proactive refresh — see [Token expiry on long runs](#token-expiry-on-long-runs). |
| `header_name` | no | `Authorization` | Header used on subsequent data calls. |
| `value_prefix` | no | `Bearer ` | Token prefix in that header. |
| `timeout_seconds` | no | `30` | Token call timeout. |

Login/password (both in Key Vault), nested token:

```json
{
  "type": "token_endpoint",
  "token_url": "https://api.example.com/login",
  "body": {
    "username": {"keyvault_url": "https://kv.vault.azure.net", "secret_name": "api-user"},
    "password": {"keyvault_url": "https://kv.vault.azure.net", "secret_name": "api-pwd"}
  },
  "token_json_path": "data.token"
}
```

Form-encoded variant with a custom output header:

```json
{
  "type": "token_endpoint",
  "token_url": "https://api.example.com/token",
  "body_format": "form",
  "body": {"api_key": {"env_var": "K"}, "grant_type": "client_credentials"},
  "token_json_path": "token",
  "header_name": "X-Auth-Token",
  "value_prefix": ""
}
```

### `oauth1` — OAuth 1.0a request signing (ERP token auth, legacy APIs)

Unlike every other type, OAuth 1.0a cannot be reduced to a fixed header: the signature covers the method, the URL and the query params of **each** request, so it is recomputed page after page.

```json
{
  "type": "oauth1",
  "realm": "1234567",
  "consumer_key": {"keyvault_url": "https://kv.vault.azure.net", "secret_name": "ns-consumer-key"},
  "consumer_secret": {"keyvault_url": "https://kv.vault.azure.net", "secret_name": "ns-consumer-secret"},
  "token": {"keyvault_url": "https://kv.vault.azure.net", "secret_name": "ns-token-id"},
  "token_secret": {"keyvault_url": "https://kv.vault.azure.net", "secret_name": "ns-token-secret"}
}
```

| Key | Required | Description |
|---|---|---|
| `consumer_key` / `consumer_secret` | **yes** | Application credentials (secret references). |
| `token` / `token_secret` | no, but together | Access token credentials. Omitting both gives two-legged OAuth 1.0a. |
| `realm` | no | Sent in the header, outside the signature. APIs that use it expect the account id here (e.g. `1234567`). |
| `signature_method` | no (default `HMAC-SHA256`) | `HMAC-SHA256` or `HMAC-SHA1`. |

Implemented on the standard library only — no extra wheel to freeze for Fabric. A JSON request body is never signed (RFC 5849 §3.4.1.3.1); a `form` body is.

> **Redirects.** The signature covers the request URL, and `requests` replays the original `Authorization` header on a same-host redirect instead of re-signing — the API then sees an invalid signature and answers 401. Point `base_url` at the final URL.

### `none` / absent

No auth header. `{"type": "none"}`, `{}` or no `auth` key.

## Pagination

The type is selected by `pagination.type`. All strategies accept:

| Common key | Default | Description |
|---|---|---|
| `items_field` | auto | Response field containing the record list, as a **dotted path** (`data.orders.edges`). Left out, the probing order is: a response that is already a list is used as-is, otherwise `data`, `items`, `results`, `value`. Explicit error if none is found, or if the configured path is absent or resolves to something other than a list. A response that is already a top-level list short-circuits this key — `items_field` is not applied to it. |
| `record_field` | absent | Dotted path unwrapped from **each item** of that list. GraphQL connections wrap every record in a `{cursor, node}` — `"record_field": "node"` keeps the record. Missing from any item ⇒ explicit error. |
| `params_in` | `query` | Where pagination and incremental params are sent: `query` (query string), `body` (merged into the request payload as JSON values), or `body_template` (each param whose `{placeholder}` appears in `body` is substituted there, the rest go to the query string). The last two require a non-`GET` `method`. |
| `params_path` | root | With `"params_in": "body"`, dotted path inside `body` under which those params are merged (GraphQL: `variables`). The branch is created if absent. |
| `max_pages` | none | Fails the run when the source has more pages than that. See [Safety bounds](#safety-bounds). |
| `max_rows` | none | Same, on the number of rows read. |

### `offset` — offset/limit

| Key | Default | Description |
|---|---|---|
| `limit` | `100` | Requested page size. |
| `limit_param` | `limit` | Name of the size query param (e.g. `top`). |
| `offset_param` | `offset` | Name of the offset query param (e.g. `skip`). |

Stops on: empty page, or partial page (`< limit`) — see [When the API does not honour the requested size](#when-the-api-does-not-honour-the-requested-size). The offset advances by the number of rows actually received, never by `limit`.

```json
{"type": "offset", "limit": 500, "limit_param": "top", "offset_param": "skip"}
```

Runnable source: [examples/rest_api_paginated.py](../examples/rest_api_paginated.py).

### `page` — page number (announced total supported)

| Key | Default | Description |
|---|---|---|
| `page_param` | `page` | Name of the page-number query param. |
| `start_page` | `1` | First page number (use `0` for zero-based APIs). |
| `size_param` | absent | Name of the page-size query param; only sent if `page_size` is also set. |
| `page_size` | absent | Requested page size. |
| `total_pages_header` | absent | Response header carrying the total page count (e.g. `X-Total-Pages`). Read on the first response; explicit error if missing or non-numeric. |
| `total_pages_field` | absent | Dotted path to the total page count **inside the body** (e.g. `pagination.total_pages`). Same rules; mutually exclusive with `total_pages_header`. |

Stops after: `total_pages` pages when either is set; otherwise empty page, or partial page when `page_size` is known — see [When the API does not honour the requested size](#when-the-api-does-not-honour-the-requested-size).

```json
{"type": "page", "page_param": "page", "size_param": "per_page", "page_size": 100, "total_pages_header": "X-Total-Pages"}
```

The Rails/Kaminari envelope puts that count in the body instead, next to the records:

```json
{"type": "page", "page_param": "page", "size_param": "per_page", "page_size": 50, "items_field": "bookings", "total_pages_field": "pagination.total_pages"}
```

for a response shaped like `{"pagination": {"current_page": 1, "total_pages": 4, "per_page": 50}, "bookings": [...]}`.

Either one is worth the trouble over the stop-on-partial-page fallback: it saves the probing call that discovers an empty page — which counts against a daily API quota — and, more importantly, it does not mistake a short *intermediate* page for the end of the data.

Runnable source: [examples/rest_api_paginated.py](../examples/rest_api_paginated.py).

### `keyset` — filter by the last key seen (seek method)

Each page is filtered by the value of `key_field` taken from the **last record of the previous page**, sent back in `key_param`. Unlike `offset`, the cost of a page does not grow with its depth and nothing caps it: this is the only strategy that reaches the bottom of a multi-million-row table on APIs that bound the offset — some stop at 100 000, which is what forces month-by-month slicing.

| Key | Required | Default | Description |
|---|---|---|---|
| `key_field` | **yes** | — | Dotted path of the key inside a record (`id`, `meta.cursor_id`). |
| `key_param` | **yes** | — | Param carrying the key on the next request — or the `{placeholder}` name with `"params_in": "body_template"`. |
| `initial_value` | no | none | Key used on the very first request. Required with `body_template`, otherwise the placeholder has nothing to resolve to. |
| `value_format` | **yes** with `body_template`, otherwise no (default `any`) | `any` | Validation applied to the key before it is sent: `any`, `numeric`, `iso_date`, `iso_datetime`. |
| `limit` | no | none | Page size. |
| `limit_param` | no | `limit` | Param carrying it. |

**The source must be sorted by `key_field`, with unique values.** That is inherent to the method, not a limitation of the library: a key that goes backwards would re-read pages forever, and a duplicated key would skip everything sharing it. The library checks that the key advances from page to page and stops with an explicit error if it does not — it never loops.

Stop conditions: an empty page, a page shorter than `limit`, or `key_field` missing from the last record (an error — the next page cannot be built).

Query-string form (`since_id`, `starting_after`…):

```json
{
  "type": "keyset",
  "key_field": "id",
  "key_param": "since_id",
  "limit": 250
}
```

SQL-over-REST form, where the key belongs inside the query itself:

```json
{
  "method": "POST",
  "body": {"q": "select id, amount from transactions where id > {since_id} order by id"},
  "pagination": {
    "type": "keyset",
    "key_field": "id",
    "key_param": "since_id",
    "params_in": "body_template",
    "value_format": "numeric",
    "initial_value": 0,
    "limit": 1000,
    "limit_param": "rows"
  }
}
```

The key comes back from the API, so with `body_template` it is interpolated into a query and `value_format` is **required** — same rule, and the same reason, as the incremental watermark.

`body_template` routes **per param**, not per request: a param whose `{placeholder}` appears in `body` is substituted there, every other one goes to the query string. Both channels of a request stay available, which is what the shape above needs — a SQL-over-REST endpoint takes the key inside the SQL and `limit` as a query param:

```
POST /sql?limit=1000
Body: {"q": "select id, amount from transactions where id > 2000 order by id"}
```

Nothing is silently dropped: a param always lands in whichever channel can carry it. The placeholder named by `key_param` must exist in `body` — with `template_paths`, inside one of the declared branches — or the config is rejected, since the key would have nowhere to go.

Top-level `params` and a `query_param` watermark are both fine here; they take the query string while the key takes the body.

The watermark and the key can share one body — the watermark bounds the window, the key walks it:

```json
{"q": "select id, ts from t where ts > '{watermark}' and id > {since_id} order by id"}
```

### `next_link` — next-page URL in the response

| Key | Default | Description |
|---|---|---|
| `next_field` | `next` | Response field containing the next-page URL (e.g. `@odata.nextLink` for Microsoft APIs). A relative URL (`/v1/items?page=2`) is resolved against the URL of the page that gives it. |
| `allowed_hosts` | none | Bare host names (no scheme, port or path) the next-page URL may point to besides the host of `base_url` — a CDN, a regional host. |

The `params`/`incremental` query params are sent on the first call only — the next-page URL already carries its own. Stops when the field is absent or `null`.

**The next-page URL must stay on the origin of `base_url`** (same scheme, host and port). It is chosen by the API, and the request that follows carries the session's credentials: without this check a compromised endpoint could name any host and receive them. A relative URL is resolved first, so the URL checked is the one requested. A URL pointing elsewhere fails the run before any request is sent, and the message says which host. A host listed in `allowed_hosts` is followed, but never from `https` down to `http`.

```json
{"type": "next_link", "next_field": "@odata.nextLink", "items_field": "value"}
```

`next_field` is a top-level response key, not a dotted path — `@odata.nextLink` works because that is the key, dot included, whereas a URL nested under `links.next` is out of reach.

Runnable sources: [examples/rest_api_paginated.py](../examples/rest_api_paginated.py), and OData end to end (Microsoft Graph, Business Central) in [examples/microsoft_graph_odata.py](../examples/microsoft_graph_odata.py).

### `cursor` — opaque cursor (GraphQL connections)

| Key | Default | Description |
|---|---|---|
| `cursor_param` | **required** | Name of the param carrying the cursor. Sent from the second request onwards — the first goes without it. |
| `cursor_field` | **required** | Dotted path to the next cursor in the response (`data.orders.pageInfo.endCursor`). |
| `has_more_field` | absent | Dotted path to a boolean saying whether another page exists (`data.orders.pageInfo.hasNextPage`). |
| `limit` | absent | Requested page size; only sent if set. |
| `limit_param` | `limit` | Name of the size param (GraphQL: `first`). |

Stops when: `has_more_field` is false; or, without it, on an empty page or a `null`/absent cursor.

`has_more_field` is worth setting whenever the API provides it. A heavily filtered connection can return an **empty page in the middle** of the results, which every "stop on empty page" heuristic reads as the end. Conversely, a response announcing a next page while carrying no cursor raises rather than truncating — a partial load reported as `success` is worse than a failed run.

A cursor that does not advance between two requests also raises, instead of looping forever.

```json
{
  "type": "cursor",
  "items_field": "data.orders.edges",
  "record_field": "node",
  "cursor_field": "data.orders.pageInfo.endCursor",
  "has_more_field": "data.orders.pageInfo.hasNextPage",
  "cursor_param": "after",
  "limit": 250,
  "limit_param": "first",
  "params_in": "body",
  "params_path": "variables"
}
```

Full GraphQL source, auth to Delta: [examples/graphql_cursor_api.py](../examples/graphql_cursor_api.py). The same strategy against a flat REST response, cursor in the query string: [examples/rest_api_paginated.py](../examples/rest_api_paginated.py).

### `none` / absent

A single HTTP call, no loop. The common keys still apply: `items_field` and `record_field` locate and unwrap the records of that one response, which a nested payload (a GraphQL query returning fewer than one page of results) needs just as much as a paginated one.

```json
{"type": "none", "items_field": "data.shop.metafields.edges", "record_field": "node"}
```

> **Offset ceilings.** Some APIs refuse an offset beyond a hard limit (100 000 is a common one). Past that point, split the source into bounded slices — one run per month or per id range, with the bounds in the query — rather than paging further.

### Safety bounds

`max_pages` and `max_rows` bound a run whose order of magnitude is known. Exceeding one is an **error**, not a clean stop: truncating silently would produce a `success` run short of part of its data, which is the failure mode this library exists to avoid. Rows already written stay written, and the message says what happened. Reaching one is not an error: a source that ends exactly on the bound is read in full. To tell the two apart, the run requests the page after the bound — if the source ends there, the run succeeds; if a page comes back, it is not written and the run fails. That costs one request, on runs that hit the bound only. A page that takes the row count past `max_rows` proves the source is larger on its own: it is written, then the run fails, with no extra request.

Independently of any configuration, a page **identical to the one before it** stops the run. An API that clamps an out-of-range page number and serves the first page again has no natural stop condition — the notebook used to run until its timeout, memory climbing. The strategies that read a cursor, a next link or a keyset key have their own no-progress checks on top.

#### When the API does not honour the requested size

A page smaller than the requested size ends the pagination — unless no full page has been seen yet, in which case one more request is made before concluding. The two situations that produce a first short page are indistinguishable from that page alone: a source of 100 rows, and an API capping pages at 100 while `limit` asks for 1000. The library used to read both as "the end", so a `limit` the API refused truncated the load after a single page and the run was still reported as `success`.

If that extra request comes back with rows, the cap is real: pagination continues at the size actually served, and `RunResult.warnings` says which size the API imposes so the config can be corrected. If it comes back empty, the source was simply short and nothing is reported. A run that has already seen one full page never pays for the extra request, which is the common case.

## Batched writes

Records are written to Delta in batches of `batch_size` rows (default 50 000) instead of being accumulated for a single write at the end of the run. The memory of a run no longer depends on the size of the source, and a run that breaks on page 900 leaves the first 899 pages in the table rather than losing everything. A source smaller than `batch_size` still produces exactly one commit.

`RunResult.rows_loaded` — and the `rows_loaded` column of `log_runs` — count the rows **actually written**, including on a failed run.

**This makes ingestion at-least-once.** A failed run can leave partial data behind. Rows of a given run all carry the same `_flume_run_id`, so a failed run is identifiable and removable:

```sql
DELETE FROM bronze.my_table WHERE _flume_run_id = '<the failed run_id>'
```

For a run over a window you can name — a backfill slice, a reload — [`write.mode: "replace_where"`](#write-mode) removes the need for that cleanup entirely: the rerun replaces the window instead of adding to it.

Sizing `batch_size` is a trade-off: smaller means less memory and finer-grained resumption, but more Delta commits and more small files. Leave it alone unless a run runs out of memory (lower it) or a source is small and frequent (raise it above its row count to keep one commit per run).

### Resuming with `incremental.checkpoint`

Without `checkpoint`, the watermark is committed once, at the end of a successful run: a failed run never advances it, and the next run replays the whole window — the rows already written become duplicates.

With `"checkpoint": true`, the watermark is committed after each batch. An interrupted run resumes where it stopped, and only the last incomplete batch is replayed.

This is only correct if **the source returns its rows sorted by `incremental.field`**. Otherwise a batch could carry a value lower than an already-committed watermark, and resuming would skip rows that were never written. The library checks this: a batch that goes backwards fails the run with an explicit message, before writing anything, rather than advancing a watermark that would silently lose data. Add an `ORDER BY` to the query, or leave `checkpoint` off.

Data is always committed **before** its watermark. If the watermark commit fails after the data commit, the next run replays the window and duplicates — recoverable through `_flume_run_id`. The opposite order would lose the rows for good.

## Write mode

By default every run **appends**. That is the safe behavior and it stays the default, but it makes a backfill a one-shot operation: rerunning a slice that failed halfway, or reloading a month whose source data was corrected, adds a second copy of every row. `write` gives three ways out.

| Key | Required | Description |
|---|---|---|
| `mode` | no (default `append`) | `append`, `overwrite`, `replace_where`, or `merge`. |
| `replace_where` | **yes** with `mode: "replace_where"` | SQL predicate over the **target table**. The rows it matches are deleted, and the run's rows written in their place — Delta's `replaceWhere`. |
| `merge_keys` | **yes** with `mode: "merge"` | Columns that identify a row. A row whose key exists is updated, the others are inserted. |
| `when_matched` | no (default `update`) | What a matching row does. Only `update` exists for now. |
| `partition_by` | no | Partition columns of the target table. Fixed at creation. |
| `column_types` | no | Types declared for named columns: `{"amount": "decimal(18,4)", "day": "date", "id": "string"}`. A declared column exists in the table even when the API omits the field. See [Typed columns](#typed-columns) and [Declaring the whole schema](#declaring-the-whole-schema). |

```json
"write": {
  "mode": "replace_where",
  "replace_where": "trandate_iso >= '2026-01-01' AND trandate_iso < '2026-02-01'"
}
```

Rerunning that configuration leaves exactly one copy of January, however many times it runs. `mode: "overwrite"` does the same for the whole table — a reference table reloaded in full, where the source is the truth and history is not kept.

### The predicate must match what the source returns

delta-rs validates it: if a written row falls outside `replace_where`, the commit is **refused** and the run fails without touching the table. This is a feature — a predicate on January combined with a query returning February would otherwise delete January and write February into it. Derive both from the same bounds, as [examples/sql_over_rest_api.py](../examples/sql_over_rest_api.py) does for its monthly slices.

The predicate runs against the *target* table, so it can only use columns already written there, plus the `_flume_*` lineage columns. Remember that this library writes dates as **strings** — it does no temporal typing — so `trandate >= '2026-01-01'` is a string comparison, and the column has to be projected in an ISO-ordered format for it to mean anything. A window that does not exist in the table yet is not an error: nothing is deleted, the rows are simply written. Backfilling a new month and replaying an old one take the same path.

`replace_where` is **not templated**: a `{month}` marker would stay literal, match no row, and the run would replace nothing. The configuration is a Python dict — build the string in the notebook, one window per run. A placeholder found in it fails validation rather than running.

### A source that returns nothing replaces nothing

If a run loads zero rows, no replacement happens and the target keeps its previous contents. This is deliberate: an API that is down, a filter that is too narrow and a token missing a scope all answer "0 rows", and emptying a window on that signal would destroy data without anything having failed. Because the natural expectation is the opposite, the run says so — `RunResult.warnings` carries an explicit message, and a run reported as `success` with a warning is worth reading.

### What a failed run leaves behind

The replacement is committed with the first batch, so a run that breaks at batch 3 of 10 leaves the window holding those three batches — and the contents it replaced are gone. Delta keeps the previous version (`RESTORE`, or a time-travel read, recovers it until it is vacuumed), but the live table is short of the rest until the run is replayed. Replaying it is exactly what this mode makes safe: rerun the same configuration and the window is rebuilt whole.

A source under `batch_size` writes one batch and never sees this: the replacement and the data land in the same commit, all or nothing.

### Not compatible with `incremental.checkpoint`

The replacement happens **on the first batch only**; later batches of the same run append. Applying the predicate to every batch would make the batches of one run erase each other, leaving a 300 000-row run with only its last 50 000.

That is also why `checkpoint` is refused with a replacing mode: resuming mid-run would restart from the watermark and replace the window a second time, erasing what the interrupted run had already written into it. A backfill is replayed from the start of its window, not from its middle — the combination fails validation.

### `merge` — keep the latest version of each object

`replace_where` needs a window you can describe in terms of **columns of the target table**. Some sources cannot give you one: an invoice reappears, changed, when it is paid; the date the API filters on is not a field of the response. There is no predicate to write. `"mode": "merge"` identifies the row instead:

```json
"write": {"mode": "merge", "merge_keys": ["Invoice_ID"]}
```

Each batch is merged into the table (Delta's `MERGE`: `when matched update all`, `when not matched insert all`). Every column of a matching row is replaced — `_flume_run_id` and `_flume_ingested_at` included, so a row always names the run that last wrote it — and a row with a new key is inserted. Rerunning the same window leaves the row count unchanged.

- **The table is created by the first batch**, through the same write path as `append`, with the same type inference. A new column in a later batch is added to the table (`merge_schema`); a column that exists keeps the table's type, so a batch of integers merges into a column of floats.
- **Duplicate keys inside one batch are collapsed before the merge**, the last occurrence winning: delta-rs refuses a `MERGE` where several incoming rows match one target row, and an API that returns two versions of an object in one response is exactly that.
- **A record without a value for a key fails the run**, before anything is written: `NULL` never equals `NULL`, so such a row would match nothing and be inserted again at every run.
- **It is idempotent**, so — unlike the replacing modes — it is allowed with [`incremental.checkpoint`](#resuming-with-incrementalcheckpoint): resuming replays rows that simply update.
- **`rows_inserted` and `rows_updated`** on `RunResult` are the counts delta-rs reports, summed over the batches of the run. A key first inserted by one batch and updated by a later batch of the same run counts once in each.
- **Nested values** (a list of lines inside an invoice) are stored as a JSON string, like everywhere else; they are compared as part of the row, not as part of the key.
- **A source that returns nothing changes nothing**, as for the other modes; under `incremental` the run says so in `warnings`.

A merge rewrites the data files that hold matching keys, so it costs more than an append on a large table. Partition on a column your keys correlate with if that matters. Measured on a local filesystem — a 1 000 000-row table in four files, a batch of 100 000 rows half updating and half inserting, keys spread at random across the files — one merge took 0.08 s and rewrote all four files (950 000 rows copied): **the cost of a batch follows the size of the table, not the size of the batch**. A 2.8 M-row table merged in 56 batches of 50 000 therefore rewrites itself 56 times. OneLake adds network latency to every file and was not measured; a larger `batch_size` or a partition the keys follow are the levers. It needs a delta-rs with `merge_schema` on `DeltaTable.merge`; the declared floor, `deltalake>=1.3.2`, is the lowest version the test suite passes on.

### Every mode side by side

[examples/write_modes.py](../examples/write_modes.py) runs through all of them against one API: append, full overwrite, a date window, an id range, a rolling window, partitioning, an empty source, a predicate that disagrees with its query, and the `checkpoint` combination the library refuses.

### Partitioning

`partition_by` sets the partition columns **when the table is created**. Delta fixes them at that point: passing them for an existing unpartitioned table fails with an explicit message, since changing them means rewriting the table whole, which this library does not do. Partition on a column a `replace_where` predicate filters on and the replacement only rewrites the matching partitions.

The library never runs `OPTIMIZE` or `VACUUM` by itself — that would be long writes in the middle of a run. A table written batch after batch accumulates small files (at least one per batch), and `replace_where` and `overwrite` leave the files they replace on disk until they are vacuumed. `compact_data_tables` does both between two runs:

```python
from flume_lib import compact_data_tables

compact_data_tables(["bronze.orders", "bronze.invoices"])                 # merge the small files
compact_data_tables(["bronze.orders"], vacuum=True, retention_hours=336)  # and purge what is unused
```

It returns, per table, `files_removed` and `files_added` (and `files_vacuumed` with `vacuum=True`). `vacuum=True` deletes the files the table no longer uses and no recent read can claim, so the table can no longer be read as of a date older than `retention_hours` — which is at least 168 (7 days), Delta refusing a shorter purge. Row contents never change. A table that does not exist is a `ValueError` raised **before** any table is touched: on a data table that is nearly always a typo, unlike the technical tables, which may legitimately not exist yet. Run it while no run is writing the same table. The technical tables have their own, [`compact_technical_tables`](#keeping-the-technical-tables-small).

### A body on a GET

HTTP gives a body on a `GET` no defined semantics, and most APIs drop it without a word, so a `body` alongside `"method": "GET"` is refused by default — the mistake is common and silent. Some APIs do read one, though, and put their filter nowhere else: the incidents endpoint of SolarWinds Service Desk is one. `"allow_body_on_get": true` declares that exception.

Once declared, a `GET` follows exactly the same paths as a `POST`: `pagination.params_in` decides where the parameters go, not the method. Pagination therefore stays in the query string while the filter lives in the body, with nothing special to write:

```json
{
  "method": "GET",
  "allow_body_on_get": true,
  "body": {"updated_from": "{watermark}"},
  "pagination": {"type": "page", "page_param": "page", "size_param": "per_page", "page_size": 100},
  "incremental": {
    "enabled": true, "field": "updated_at", "inject": "body_template",
    "placeholder": "watermark", "value_format": "iso_datetime", "normalize": "utc_iso"
  }
}
```

The flag only lifts a refusal; it changes nothing for a config that does not set a body.

### A session without cookies

A run keeps one HTTP session for all its pages, and that session behaves like a browser: a cookie the API sets on one response is sent back with every following request. Most APIs either set none or ignore it. Some let it win over the credential: the first request is authenticated by its token, the response sets a session cookie, and the second request — same token, plus that cookie — is answered `401`.

The symptoms are specific enough to recognise:

- the run fails with `HTTPError: HTTP 401` on the **second** request, never the first — a single-page source works, a paginated one does not;
- the same two calls in Postman behave the same way, and work again once its cookies are cleared;
- the token is valid: nothing expired between the two requests.

`"persist_cookies": false` makes the run ignore every cookie: none is stored, none is sent, for the whole run, including across a redirect.

```json
{
  "auth": {"type": "bearer_token", "token": {"keyvault_url": "https://mykv.vault.azure.net", "secret_name": "api-token"}},
  "pagination": {"type": "page", "page_param": "page", "size_param": "per_page", "page_size": 100},
  "persist_cookies": false
}
```

The default stays `true`: an API whose load balancer pins a client by cookie, or whose login is a session, relies on getting it back. Writing a `Cookie` in `headers` does not help either way — the session rewrites that header from what it holds. The token calls of `oauth2_client_credentials` and `token_endpoint` do not go through the session and never carried a cookie.

## Incremental (watermark)

| Key | Required | Description |
|---|---|---|
| `enabled` | no (default `false`) | Enables incremental mode. |
| `field` | yes if enabled | Record field whose **max** becomes the new watermark. |
| `param_name` | yes if enabled and `inject` is `query_param` | Query param sent to the API with the last watermark (e.g. `updated_since`). |
| `inject` | no (default `query_param`) | Where the watermark goes: `query_param` (a query string param) or `body_template` (substituted into the `{placeholder}` markers of `body`). |
| `placeholder` | no (default `watermark`) | With `inject: "body_template"`, the variable name to substitute. |
| `initial_value` | no | Value used on the very first run, before any watermark exists. Required in practice with `body_template`, otherwise the placeholder would have nothing to resolve to. |
| `value_format` | **yes** with `body_template`, otherwise no (default `any`) | Validation applied to the watermark before it is used: `any`, `numeric`, `iso_date`, `iso_datetime`. |
| `normalize` | no (default `none`) | Reshapes the watermark **before it is sent**: `none` leaves it exactly as read, `utc_iso` converts it to UTC in `2026-08-25T12:57:44.000Z` form. For an API that dates its records with a local offset but only filters in UTC. |
| `checkpoint` | no (default `false`) | Commits the watermark after **each batch** instead of once at the end, making an interrupted run resumable. Requires the source to return its rows sorted by `field`. See [Batched writes](#batched-writes). |
| `allow_regression` | no (default `false`) | Lets a run lower the stored watermark. Off, the watermark only moves forward. See [The watermark only moves forward](#the-watermark-only-moves-forward). |
| `window` | no | `{"upper_param", "upper_value"}`: the upper bound the request carries. Required by any `advance` but `field_max`. See [Reading the source by window](#reading-the-source-by-window). |
| `advance` | no (default `field_max`) | What the watermark becomes at the end of a run: `field_max`, `field_max_capped` or `upper_bound`. |
| `lookback` | no | Days. Sends `watermark - lookback`, stores the watermark unshifted. Needs a `yyyy-MM-dd` watermark. |

Behavior: the last watermark is read from `<log_schema>.watermark` at run start (`initial_value` is used on the very first run, and no param is sent if neither exists); the new watermark is written **only if the run succeeded**, only if there is something to write (a record carrying `field`, or an `upper_bound`), and only if it is **ahead** of the stored one — unless [`checkpoint`](#resuming-with-incrementalcheckpoint) is on, in which case it advances batch by batch.

### The watermark only moves forward

A run whose largest `field` is lower than the stored watermark used to *lower* it, so that the next run reloaded — and in append mode duplicated — everything in between. The candidate is now compared with the stored value and written only if it is strictly greater. The comparison is aware of what it is comparing: two `yyyy-MM-dd` values are compared as dates, two other texts lexicographically (right for ISO 8601 timestamps), and a number against a numeric text as numbers — the table stores the watermark as text, and the maximum of an integer `field` is an integer. Two values that cannot be compared (a text watermark against an integer field) are **not written**, and `RunResult.warnings` says so.

`"allow_regression": true` restores the previous behavior: any candidate different from the stored value is written. It exists for a `field` that legitimately goes backwards, such as a counter that restarts.

With `checkpoint`, the sort check compares batches **with each other**, never with the stored watermark: a first batch below it is a source returning older rows, not an unsorted source.

### Reading the source by window

Some APIs take a date window — `Date_From`, `Date_To` — rather than an open-ended "changed since". `field_max` was written for the second kind. On a window it is unsafe, because `field` is only ever an approximation of the date the server filtered on:

- a row **beyond the upper bound** (the field is a different date than the filter date) sets the watermark past the window, and the interval in between is never requested;
- a window whose lower bound is inclusive keeps returning the boundary day: `rows_loaded > 0`, watermark unmoved;
- an empty window writes nothing, and is requested again.

`window` and `advance` give the watermark a source of truth other than the data:

```json
"params": {"Date_To": "2026-09-28"},
"incremental": {
  "enabled": true, "field": "Last_Activity_Date", "param_name": "Date_From",
  "window": {"upper_param": "Date_To", "upper_value": "2026-09-28"},
  "advance": "upper_bound"
}
```

| `advance` | The watermark becomes | Use it when |
|---|---|---|
| `field_max` (default) | The largest `field`, as before (after the forward-only rule above). | The usual "changed since" API. **Unsafe on a window**, as above. |
| `field_max_capped` | `min(largest field, window.upper_value)` | `field` is trustworthy up to the bound, but may contain outliers beyond it. Still writes nothing on an empty window. |
| `upper_bound` | `window.upper_value`, on success, with rows or without, even if `field` is null everywhere. | `field` only approximates the filter date, or windows can be empty. |

`upper_bound` is committed **after** the data, like every watermark: a failed run advances nothing. With `checkpoint`, the batches commit the capped largest `field`, and the bound itself is only written once the whole run succeeded — a bound is a statement that the entire window was read.

`window.upper_param` must be a key of `params` and `window.upper_value` must equal its value; validation refuses a configuration where the bound sent and the bound followed could differ. At run time `upper_value` must be at least the watermark the run starts from — otherwise the run fails before the first request. Date-only values are compared as dates.

`lookback` re-requests a margin: the value **sent** is `watermark - lookback` days, the value **stored** is untouched. It covers events recorded after the fact with a date earlier than the watermark. It needs a `yyyy-MM-dd` watermark (a timestamp fails the run, rather than guessing a timezone), it does not shift `initial_value` (a floor you chose), and the lower bound stays inclusive — an exclusive one would miss rows posted later on the boundary day. The overlap it creates comes back as rows already loaded: pair it with [`merge`](#merge--keep-the-latest-version-of-each-object).

`run_source_windows` walks a long period in windows of bounded span, with the checks that a hand-written loop tends to leave out:

```python
from flume_lib import run_source_windows

results = run_source_windows(config_for, until="2026-10-23", max_span_days=31)
```

`config_for(window_end)` returns the full config of the source for a window ending at `window_end` (`yyyy-MM-dd`) — in `params` and in `incremental.window.upper_value`. It is called once with `until` to learn the source's `name` and `initial_value`, then once per window. Each iteration reads the watermark, runs `run_source` with `window_end = min(until, watermark + max_span_days)`, and stops once a window reaches `until`. It raises `WindowRunError` — never swallows — when a run fails, when a run succeeds **without advancing the watermark** (`watermark_after` not ahead of `watermark_before`: the same request would be sent forever), or after `max_iterations` windows (default 1000). `WindowRunError.results` holds the `RunResult`s so far, and a rerun resumes from the stored watermark. It returns the list of `RunResult`s; an empty list means the source was already at `until`. A complete recipe, with `merge`: [cookbook.md, section 4.3](cookbook.md#43-date-window-apis-whose-filter-date-is-not-a-response-field).

`"fail_on_empty": true` (top level) fails a run that loads no row, **before** the watermark moves — an `upper_bound` would otherwise have advanced past a window the API answered "nothing" to. Off by default; without it an empty incremental run in append mode only adds a line to `warnings`.

Sending no param at all is the right default for an API whose filter is optional, and a trap on one that requires it: such an endpoint answers 4xx on the very first run, no watermark is ever written, and every rerun repeats it. `initial_value` is what breaks that loop — treat it as mandatory whenever the vendor makes the incremental filter mandatory.

Reading, forcing or resetting that watermark between two runs — `read_watermark`, `write_watermark`, `reset_watermark`: [cookbook.md, "Operating the watermark"](cookbook.md#4-operating-the-watermark).

The max of each batch is computed **before** that batch is written, so a `field` whose values cannot be compared (mixed types) fails the run without leaving rows behind an unadvanced watermark. Comparison uses Python `max()` — works for ISO 8601 timestamps and numerics; beware of date formats that don't sort lexicographically.

`normalize` exists because the watermark makes a round trip: it is **read** from a record and **sent back** as a filter, and an API is free to disagree with itself about the format between the two. One that returns `2026-08-25T14:57:44.000+02:00` but only accepts `...Z` in its filter could not be loaded incrementally at all, since the value is otherwise reinjected verbatim. `"normalize": "utc_iso"` closes that gap, and applies to `initial_value` as well, so the first run and every run after it send the same shape. A value carrying no offset is read as UTC — the convention of `pandas.to_datetime(..., utc=True)`, and the only stable one: binding it to the machine's timezone would make a run's bound depend on where the notebook happens to execute. A value that is not an ISO 8601 instant fails the run before the first HTTP call.

Normalization applies only to what is **sent**. The watermark is still stored as the API wrote it, and the max of a batch is still taken over the raw record values — so on the night of a DST change, a lexicographic max over mixed offsets can retain a value that is chronologically earlier than the true maximum. Never later: the max is taken over rows that were actually loaded, so the bound stays at or below the most recent instant seen. The consequence is bounded to re-reading a short window, deduplicated downstream on the lineage columns; no row can be skipped.

`inject: "query_param"` sends the watermark as the **entire value** of one param: it produces `?updated_since=2026-08-01T00:00:00Z`, and cannot build an expression around it. An API whose filter is a composed string — OData's `$filter=lastModifiedDateTime ge 2026-08-01T00:00:00Z`, a SQL `WHERE` clause — needs the value *inside* a string, which is `inject: "body_template"` and therefore a non-`GET` `method`. For a GET endpoint that only accepts a composed filter, the bound has to be computed in the notebook and written into `params` there; [examples/microsoft_graph_odata.py](../examples/microsoft_graph_odata.py) shows that form, and what it costs (re-read overlap, deduplicated downstream on the lineage columns).

Runnable incremental sources: query param in [examples/rest_api_paginated.py](../examples/rest_api_paginated.py), `body_template` into a SQL `WHERE` in [examples/sql_over_rest_api.py](../examples/sql_over_rest_api.py), and into GraphQL `variables` in [examples/graphql_cursor_api.py](../examples/graphql_cursor_api.py).

## Retry

| Key | Default | Description |
|---|---|---|
| `max_attempts` | `3` | Total attempts per request. |
| `backoff_multiplier` | `1` | Exponential backoff multiplier (tenacity `wait_exponential`). |
| `max_retry_after_seconds` | `300` | Ceiling on a server-provided `Retry-After` delay. |
| `jitter` | `true` | Spreads the exponential backoff between half the delay and the full delay. `false` for the exact delay. |

Retried: network errors (connection, timeout), HTTP 429 and 5xx, and application errors whose code appears in [`errors.retryable_codes`](#application-errors-in-a-200). **Not retried**: other 4xx (401, 403, 404…) and any other application error — they fail immediately. Applies to data calls; the token call (`oauth2_client_credentials`/`token_endpoint`) is not retried.

`max_attempts` bounds every one of those causes alike, so an API answering "transient" forever costs at most `max_attempts` calls per page, not an unbounded loop.

The backoff is **dispersed** by default: each wait is drawn between half of the exponential delay and all of it. Sources started together — `run_sources` — that all receive a 429 at the same instant would otherwise come back at the same instant, and meet the same 429 again. The half that is fixed keeps a real delay: a draw from zero could replay at once. A server's `Retry-After` is never dispersed — it is an instruction, not a guess.

### Request rate

The 429 is handled after the limit has been crossed, and on an API with strict governance it is the crossing that is punished. `max_requests_per_second` spaces the requests instead:

```json
"max_requests_per_second": 2
```

One request every 0.5 s, the first one immediately. Every *attempt* counts, replays included, so a retried page does not burst. Idle time is not banked: after a pause the next requests do not leave in a burst. The counter belongs to a run — sources running in parallel under `run_sources` each have their own, so a quota shared between them is settled with `max_workers`. The token calls of `oauth2_client_credentials` and `token_endpoint` are not throttled.

The wait counts against `max_run_seconds`: a request whose turn would come after the deadline fails the run at once (`RunTimeoutError`), rather than sleeping until then to fail anyway.

When the response carries a `Retry-After` header (seconds or an HTTP date), that delay is used instead of the exponential backoff — APIs with strict governance ban clients that retry earlier than they were told to. The delay is capped at `max_retry_after_seconds`; beyond the cap the wait is truncated and the next attempt will most likely fail, which surfaces as a `failed` run in `log_runs` rather than a notebook hanging for an hour.

## Proxy and certificates

Behind a corporate proxy a run fails in two ways that look nothing alike: the proxy is not reached, or it is reached and re-issues every certificate with its own authority, which `requests` does not know (`SSLError: certificate verify failed`). Both are settled in the configuration:

```json
{
  "proxy": {"env_var": "CORP_PROXY_URL"},
  "ca_bundle": "/lakehouse/default/Files/certs/corp-ca.pem"
}
```

- **`proxy`** is the URL of the proxy, `http://` or `https://`. It applies to the data calls and to the token calls of `oauth2_client_credentials` and `token_endpoint` — the IdP sits behind the same proxy as the API. A proxy that needs a login has its credentials **in the URL**, and a password does not belong in the configuration: a literal URL carrying `user:password@` is refused, and the whole URL is given as a secret reference instead (`{"env_var": "NAME"}` or Key Vault). The resolved URL is then masked in error messages like any other secret. Without the key, `requests` still honours `HTTPS_PROXY`, `HTTP_PROXY` and `NO_PROXY` from the environment; when `proxy` is set it wins over them, which is deliberate — the library hands it to every request, because a proxy set on a `requests` session is overridden by the environment variable.
- **`ca_bundle`** is the path of a PEM file holding the authority to trust, typically one uploaded to the lakehouse Files. It replaces the default bundle for the run, so it must contain the authority that signs the API's certificate as seen *through* the proxy. A path that is not a file fails the run before any request (`NetworkConfigError`).

There is no option to turn certificate verification off, and none is planned: a trusted authority solves the actual problem, while disabling the check hands the API's credentials to anything that sits on the path. SOCKS proxies are not supported (they need an extra package, which is not in the offline batch).

## Column types in Delta

Each column is typed from **all** the values of the batch being written, not from the first non-null one:

| Values seen in the column | Delta type |
|---|---|
| integers only | `bigint` |
| floats, or integers **and** floats | `double` |
| booleans only | `boolean` |
| anything else — strings, mixed scalars, objects, lists | `string` |

Objects and lists are serialized to a JSON string. Dates and timestamps arrive as strings and stay strings unless you declare otherwise — see [Typed columns](#typed-columns); amounts inferred as `double` can be declared exact there too.

A column whose values fit none of those types — an integer beyond `bigint`, say — is still written, as text, and the degradation is reported in `RunResult.warnings`. A run can be `success` and carry warnings; that is the point. It used to be silent, which is how a column of amounts became a column of text without anyone noticing.

Within a run, the types chosen by the first batch are applied to the following ones, so a source whose later rows look different cannot produce two incompatible schemas for the same table. One case deserves attention: a column holding only nulls in the first batch is typed `string`, for want of anything to go on, and later batches conform to that — their numbers are written as text. The type cannot be revised without breaking the commit, and the table would carry it anyway, so the library reports it in `RunResult.warnings` instead of failing. A source with sparse optional fields and a small `batch_size` makes this more likely; a larger first batch makes it rarer. Across runs, the **table's type wins** — see [The table's types are a contract](#the-tables-types-are-a-contract).

### Typed columns

Inference cannot know that `1234567.89` is money, or that `"2026-01-02"` is a date. `write.column_types` says so:

```json
"write": {"column_types": {"amount": "decimal(18,4)", "invoice_date": "date", "account_id": "string"}}
```

| Type | Source values accepted | Stored as |
|---|---|---|
| `decimal(precision,scale)` | integers, floats, numeric texts (`"1234.5"`, `"1.5e3"`); precision 1 to 38, scale up to precision | `decimal(p,s)` — exact |
| `double` | integers, floats, numeric texts — never a boolean, `nan`, `inf`, or an integer beyond 2^53 (a double would round it: an identifier is a `string`) | `double` |
| `bigint` | integers, floats and numeric texts without decimals (`2.0`, `"42"`) — never a boolean, a number with decimals (it would be truncated) or one beyond 64 bits | `bigint` |
| `boolean` | `true` / `false`, or those two words as text — never `0`/`1` or `"yes"` | `boolean` |
| `date` | `yyyy-MM-dd`, or an ISO instant (`2026-01-02T03:04:05Z`), which gives its day | `date` |
| `string` | anything; objects and lists become JSON, numbers their text | `string` |

The declared type wins over the inferred one, in every write mode. **A value that does not fit fails the run** — more decimals than the scale, more integer digits than the precision allows, a non-numeric text, an invalid date. It is never rounded, truncated or turned into text: asking for a type and receiving something else would be the silent degradation this feature exists to end. Floats are read by their shortest form (`0.1`, not its binary expansion), so `0.1 + 0.2` — `0.30000000000000004` — needs a scale of 17 or more. The error names the column and the record's position in the batch, never the value, since it is stored in `log_runs`.

`timestamp` is not offered: Arrow's conversion to a time zone needs the system's tz database, which not every runtime ships. Keep timestamps as text, or declare a `date`.

Declare the type **before the first run**. Delta cannot change a column's type by writing: declaring `decimal` over a table that holds `double` fails before any write, naming both types. `double` exists for the commonest trap — a first batch of round amounts (`100`, `250`) creates an integer column, and the next batch of `1234.56` could not be stored. Declared `double`, the column is a double from the first run.

### Declaring the whole schema

An API often leaves a field out when no object of the window carries it: an optional `closed_at` is absent from every record on a day when nothing was closed, and present the next. A table built from what was received then has a different set of columns depending on the dates loaded — a query on `closed_at` fails until the first day it appears — and its type is decided by whichever batch saw it first.

**A column declared in `write.column_types` is written even when no record of the batch has it**, as nulls of the declared type. Declare every field the API can return and the table has that schema from the first run on, whatever the window:

```json
"write": {"column_types": {
  "id": "bigint",
  "status": "string",
  "amount": "decimal(18,2)",
  "ratio": "double",
  "is_closed": "boolean",
  "closed_on": "date",
  "closed_at": "string"
}}
```

- Fields that are not declared are still written, typed by inference: the declaration is a floor, not a filter. Nothing is dropped.
- A declared column that an existing table does not have yet is added by the next write, null for the rows already there.
- A declared column absent from a batch is checked against the table like any other: declared `decimal` over a table that holds `double`, the run fails before writing.
- In `merge`, a column the table already has and the batch does not carry is left out of the merge, as before, so the rows being updated keep their value for it. (A record that lacks a field other records of the same batch have is updated to null — also as before.)
- Timestamps stay `string` (see above). A run that loads no row writes nothing, so it does not create the table.

### The table's types are a contract

When the target table already exists, the type it holds decides what a batch may contain. The library reads the table's schema once at the start of a run, before the first write, and checks every column of every batch against it:

| The table holds | A batch that holds | Result |
|---|---|---|
| `bigint` | integers | written |
| `bigint` | floats, booleans, text | **the run fails**, nothing is written |
| `double` | integers or floats | written (integers become floats) |
| `double` | booleans, text | the run fails |
| `string` | anything scalar | written as text, reported in `warnings` |
| `boolean` | booleans | written |
| `boolean` | numbers, text | the run fails |
| `decimal` or `date` | — | the run fails unless the column is declared in `write.column_types` |

The refusal is deliberate. delta-rs does not reject a batch whose type differs from the table's: it **coerces** it, and what does not fit disappears without an error — a `bigint` column that receives `2.5` stores `2`. A month of round amounts followed by a month with cents is exactly how that happens. The error names the column and the two types, never a value (it is stored in `log_runs`). A column the batch does not have is written as null, and a column the table does not have yet is added, as before. `merge` applies the same rule; so does `overwrite`, because Delta keeps the old column type even when the whole table is replaced.

To get out of a table that froze the wrong type, rewrite the column:

```python
from flume_lib import retype_columns

retype_columns("bronze", "ledger", {"amount": "double"})   # rows rewritten
```

`retype_columns(target_schema, target_table, column_types, lakehouse_tables_path=…, storage_options=None)` takes the same types as `write.column_types`. Every value is checked **before** anything is written, and one that does not fit stops the call with a count (never the values): text that is not a number, a `decimal` that would be rounded, an integer beyond 2^53 going to `double`, text that is not an integer going to `bigint` or not `true`/`false` going to `boolean`. A `double` column does not become a `bigint` (a truncation). A float is not converted to a `decimal` (its value is binary: the conversion is a rounding), and a partition column cannot be retyped. The table is rewritten in one atomic commit, so its cost follows the size of the table, and the previous version stays readable by time travel until it is vacuumed. Run it between runs, not during one.

## Running several sources

`run_source` runs one. The loop around it — `for source in sources: run_source(source)` — was rewritten in every notebook, with or without a `try`, a summary, or anything that made the notebook *fail* when a source had: and it is the notebook's failure that a Fabric pipeline sees. `run_sources` is that loop, written once:

```python
from flume_lib import run_sources

outcome = run_sources(sources)       # a list of source configs
print(outcome)                       # a total, then one line per source
outcome.raise_for_failures()         # last line of the notebook
```

```text
3 source(s): 2 succeeded, 1 failed, 0 skipped — 12345 row(s) in 41.2 s
  ok       orders  12000 row(s), 24 page(s), 30.1 s
  ok       invoices  345 row(s), 3 page(s), 11.1 s, 1 warning(s)
  FAILED   customers  0 row(s), 1 page(s), 0.4 s  HTTPError: HTTP 404 on https://…
```

| Parameter | Default | Effect |
|---|---|---|
| `configs` | — | A list of source configurations. Every source needs a unique `name`. |
| `lakehouse_tables_path`, `storage_options`, `log_schema`, `dry_run` | as `run_source` | Passed to every run. |
| `max_workers` | `1` | Sources run at the same time, in threads (a run mostly waits for the network). `1` runs them one after the other, in the order given. |
| `stop_on_failure` | `False` | After the first failed source, none starts. Those already running finish; the ones that never started are listed in `outcome.skipped`. |
| `on_progress` | `None` | `on_progress(source_name, pages, rows)`, after each page of each source. With `max_workers > 1` it is called from several threads at once. |

A failing source never stops another by default: each goes through `run_source`, which never raises. `SourcesResult` holds `results` (in the order given, whatever finished first), `succeeded`, `failed`, `skipped`, `rows_loaded`, `ok`, and `summary()`. `raise_for_failures()` raises `RunSourcesError` — carrying the whole outcome — if a source failed **or was skipped**; call it last, so the pipeline sees the failure once everything that could run has run.

The arguments are checked before the first request, and refused with a `ValueError`: a configuration that is not an object, a missing or duplicate `name` (two sources would share one watermark and one lock), a bad `max_workers`. A *source* that is invalid is not a `ValueError`: it is a failed run like any other, and the others go on. With `max_workers > 1`, two sources that write the same `target_schema.target_table` are refused too — their commits to one table would conflict; run them one after the other.

### Concurrent writers

Sources running together all write to the same three technical tables (`log_runs`, `watermark`, `run_locks`). That is safe — they only ever receive appends — but on a lakehouse where these tables do not exist yet, the first commits race to create them, and Delta refuses the losers. Measured: with eight writers creating one table at once, six commits were refused. A commit that loses is now **replayed**: it wrote nothing, so replaying is safe, and it starts again from a fresh view of the table after a short random pause (up to 6 attempts). The same applies to your data tables and to `merge`, and to two notebooks running at the same time, not only to `run_sources`. A write that loses six times in a row fails with an error saying that another writer kept committing.

## Technical tables

Created automatically on first run in `<log_schema>` (default `flume`):

| Table | Columns |
|---|---|
| `watermark` | `source_name`, `last_value`, `updated_ts` — one row appended per advance (the current value is the max `updated_ts` per source). Appended rather than upserted so that sources can commit concurrently; `reset_watermark(source_name)` removes a source's rows. |
| `log_runs` | One row per `run_source` call, success or failure. `run_id`, `source_name`, `start_ts`, `end_ts`, `status`, `rows_loaded`, `error_message`, then the detail of the run: `warnings` (the `RunResult.warnings`, joined with ` \| `, NULL when there are none, capped like `error_message`), `pages`, `retries`, `token_renewals`, `rows_inserted`, `rows_updated`, `duration_seconds`, `watermark_before`, `watermark_after`, `window_end`, `target_table` (`schema.table`), `write_mode` and `lib_version`. A table created by an earlier version gains these columns at its next write; its older rows have them NULL. |
| `run_locks` | `source_name`, `run_id`, `state` (`acquired` / `released`), `ts`, `expires_ts` — only for sources with `single_instance`. See [One run at a time](#one-run-at-a-time). |

`error_message` holds the exception type and message of whatever failed. When the failure came from an [application error](#application-errors-in-a-200), that message is the API's own, truncated to the first 3 errors and 500 characters — a GraphQL error quotes the failing query in full, and `log_runs` is a table, not a log file. URLs in it are stripped of their query string (see [docs/security.md](security.md)).
