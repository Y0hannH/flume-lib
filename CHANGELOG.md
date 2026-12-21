# Changelog

All notable changes to this project are documented here. Versions follow [semantic versioning](https://semver.org/); until 1.0.0, minor versions may contain breaking changes — these are always listed first.

## [0.24.1] — 2026-12-21

Dependency refresh, no change to the library's code or behaviour.

### Security

- **urllib3 is updated from 2.8.0 to 2.8.1** in the pinned runtime set, and therefore in the offline bundles. 2.8.1 fixes four vulnerabilities: sensitive proxy headers disclosed through tunnels on redirects (CVE-2026-141412), memory exhaustion on multi-member gzip streams (CVE-2026-141413), a denial of service on chunked responses with negative chunk sizes (CVE-2026-141414), and an infinite loop on chunked Brotli streams with `brotlicffi` (CVE-2026-141415). The 0.24.0 bundles carry 2.8.0: replace them with the 0.24.1 ones.

## [0.24.0] — 2026-12-16

The breaking changes wanted before 1.0, in one release. No change to how data is read or written: tables and watermarks written by 0.23 are used as they are.

### Breaking

- **`name` is required on every source.** It was optional, and every source without one got the same identity: two unnamed incremental sources shared a watermark, so the second started from the first one's and could load nothing while its run ended `success`. A config without a `name`, or with one that is not a non-empty string, is now a `ConfigError` before any request is made.
- **The `*_env_var` auth keys are removed** (`token_env_var`, `key_env_var`, `username_env_var`, `password_env_var`, `client_id_env_var`, `client_secret_env_var`, `consumer_key_env_var`, `consumer_secret_env_var`, `token_secret_env_var`). They duplicated the secret reference. A config that uses one is refused with the replacement: `"token_env_var": "MY_TOKEN"` becomes `"token": {"env_var": "MY_TOKEN"}`.
- **The `schema` parameter of `read_watermark`, `write_watermark`, `reset_watermark` and `compact_technical_tables` is renamed `log_schema`**, the name `run_source` already used for the same thing. Positional calls are unaffected.
- **Python 3.10 is no longer supported**; the library needs Python 3.11 or newer. 3.10 reached end of life in October 2026, and deltalake 1.7 dropped it. The release carries bundles for 3.11 and 3.12, both with deltalake 1.7.0. A notebook on a 3.10 kernel stays on 0.23.0.

### Upgrading from 0.23

Check first that the notebook's kernel is Python 3.11 or 3.12. Then:

1. **Give a `name` to every source that has none.** To find them: `SELECT DISTINCT target_table FROM flume.log_runs WHERE source_name = '<sans_nom>'`.
2. **If one of them is incremental, seed its watermark before its first 0.24 run**, otherwise it starts again from `initial_value` (and, in append mode, loads its history a second time). Take the value from its own table — `SELECT MAX(<incremental.field>) FROM <target_schema>.<target_table>` — and store it under the new name:

   ```python
   from flume_lib import write_watermark

   write_watermark(source_name="invoices", last_value="2026-12-15T08:30:00Z")
   ```

   Do not copy the watermark stored under `<sans_nom>`: it belongs to whichever unnamed source wrote last.
3. **If several unnamed sources were incremental, check their tables against the API.** They shared a watermark, so rows may never have been loaded, and seeding from `MAX` will not bring those back: reload the period in doubt.
4. Replace any `*_env_var` key by the `{"env_var": …}` reference.
5. Replace `schema=` by `log_schema=` in calls to the four functions above.

`validate_config(config)` reports 1 and 4 without calling the API or writing anything.

### Added

- [`docs/stability.md`](docs/stability.md): what semantic versioning will cover from 1.0, and what is internal.

## [0.23.0] — 2026-11-17

A code quality pass: two fixes, relative `next_link` URLs, and the run split into a client, a writer and the run itself.

### Breaking

- **`flume_lib.auth.build_auth()` and `flume_lib.auth.build_auth_headers()` are removed.** Neither was exported from `flume_lib` nor documented, and the library itself stopped using them when `AuthProvider` arrived. Code that imported them from `flume_lib.auth` should build an `AuthProvider(auth_config)` and read `.headers()` and `.signer`.
- **Internal modules moved.** `flume_lib.source` only holds `run_source`, `RunResult` and the preparation and recording of a run. The HTTP client (retry, throttle, bounded reads, redirect and cookie handling, `RunTimeoutError`, `ResponseTooLargeError`, `APIError`) is in `flume_lib.http_`, and the batch writer and its watermark logic (`IncrementalError`, `EmptyResultError`, the lineage column names) in `flume_lib.writer`. Nothing exported from `flume_lib` changes; only imports of those names from `flume_lib.source` are affected.

### Changed

- **`next_link` follows a relative next-page URL.** An API answering `"next": "/v1/items?page=2"` used to fail the run, because `requests` refuses a URL without a host. The URL is now resolved against the page that gives it, before the origin check, so the URL checked is the one requested; `//other-host/…` resolves to another host and is still refused.
- The message appended when the `log_runs` row cannot be written is now in English, like every other message: `log_runs write failed — …` (it was `écriture log_runs impossible — …`).

### Fixed

- **A source that ends exactly on `max_pages` or `max_rows` no longer fails.** The bound fired on the count alone: a source of exactly `max_pages` pages was read in full and the run still ended `failed`, because it had stopped before observing the end. The run now requests the page after the bound — if the source ends there, the run succeeds; if a page comes back, it is not written and the run fails. That costs one request, on runs that hit the bound only. A page that takes the row count past `max_rows` still fails the run at once, after being written, as before. The error message now says the source has *more than* the bound.
- **A literal secret allowed by `allow_literal_secrets` is now redacted from error messages and `log_runs`.** A credential read from an environment variable or Key Vault was masked; the same value written in the configuration was not, so an API echoing it in an error body put it in clear text in `log_runs`. The secret fields of `auth` (`token`, `key`, `password`, `client_secret`, `consumer_secret`, `token_secret`), the `token_endpoint` body and header values whose name looks sensitive, and top-level `headers` with such a name are now registered like resolved secrets. Public identifiers (`client_id`, `username`, `consumer_key`) and other literals are left readable.

### Internal

- **The tests read responses the way production does.** The HTTP doubles were plain objects with a `.json()`, so the library kept a branch for them and its streaming read — the response-size cap, the deadline checked during the body — ran in a handful of tests only. `tests/fakes.py` now provides a `FakeResponse` that is a real `requests.Response`; every test goes through the streaming read, and the branch is gone. Three copies of a one-page session became one.
- Code quality: one dotted-path walker instead of four; the advance and write-mode names defined once; the declared-type checks of `_delta.py` share their parsing; `_build_fetch_page` returns a typed `PageFetcher`; ruff's `BLE` and `RUF100` rules make every broad `except` carry its reason. Tests cover a `log_runs` write failure.

## [0.22.0] — 2026-11-17

A table with the same columns whatever the dates loaded.

### Changed

- **A column declared in `write.column_types` is written even when no record of the batch has it**, as nulls of the declared type. It used to be skipped, so a table only had the fields the API returned on the windows loaded so far: an optional field absent from every record one day and present the next gave a table whose columns depended on the dates, and a query on that field failed until it first appeared. Declaring every field the API can return now gives the table that schema from its first write. For an existing source this adds the declared columns the table does not have yet (null for the rows already there); no value changes. A declared column absent from a batch is also checked against the table's type, so a declaration that conflicts with the table fails the run even on a day the field is missing. `merge` is the one exception: a column the table already has and the batch does not carry stays out of the merge, as before — a column of nulls in a MERGE source would erase the value of every updated row.

### Added

- **`bigint` and `boolean` in `write.column_types`** (and `retype_columns`), so that a whole schema can be declared, not only the types inference cannot guess. `bigint` takes integers, and floats or numeric texts without decimals; a number with decimals fails the run rather than being truncated, as does one beyond 64 bits. `boolean` takes `true`/`false` and those two words as text — not `0`/`1`. `retype_columns` converts text to either after checking every value; it does not turn a `double` column into a `bigint`.

### Documentation

- `docs/configuration.md`: "Declaring the whole schema".

## [0.21.0] — 2026-11-13

One option, for an API that answers `401` from the second request on.

### Added

- **`persist_cookies`** (default `true`). A run keeps one `requests` session for all its pages, and a session behaves like a browser: the `Set-Cookie` of page 1 goes back with page 2. Some APIs then let that session cookie win over the `Authorization` header, and refuse a request whose token is valid. Seen on a `bearer_token` source with `page` pagination: page 1 passed, page 2 was a `401`, every time — and the same two calls in Postman did the same until its cookies were cleared. `"persist_cookies": false` makes the run ignore every cookie: none is stored, none is sent. A cookie policy on the session's jar is not enough for that — `requests` follows a redirect with a jar of its own, so a cookie set by a `302` still reached its target (measured on requests 2.34) — and the `Cookie` header is also removed from every redirected request. There was no workaround in the config: a `Cookie` written in `headers` is rewritten by the session from its jar. The default stays `true` so that no existing source changes: an API pinned to a backend by a load-balancer cookie relies on getting it back. A value that is not a boolean is a `ConfigError`, before any request. The token calls (`oauth2_client_credentials`, `token_endpoint`) never went through the session and are unchanged.

### Documentation

- `docs/configuration.md`: "A session without cookies", with the symptoms that tell this case from a bad token. Both cookbooks point to it from the `HTTP 401` row of their error tables, and `examples/limits_and_network.py` shows the key.

## [0.20.0] — 2026-10-24

A run that tells the truth about what it wrote, and that can run with others. Six pieces that came out of one question — what is still missing, functionally — each reproduced on the installed stack before it was fixed: a table whose column type silently truncated the next batch, a `log_runs` that said nothing of a run's warnings or cost, the loop every notebook rewrote around `run_source`, a 429 handled only after the limit was crossed, no way through a corporate proxy, and data tables that nothing ever compacted.

**Before upgrading**, one breaking change: a source that has been silently truncating values into an integer column **fails on its next run** (see the first item below). Run `run_source(config, dry_run=True)` is not enough to see it — the check reads the target table, which a dry run does not touch. If a table already froze the wrong type, `retype_columns` is the way out.

### Changed — breaking

- **The type a table already holds is a contract, and a batch that does not fit it fails the run.** delta-rs does not reject a batch whose type differs from the table's: it coerces it into the table's type, and what does not fit disappears without an error or a warning. Measured on deltalake 1.6.2: a `bigint` column receiving `[2.5, 3.7, -0.9]` stores `[2, 3, 0]`, a boolean becomes `1`, and the run is `success`. On a source loaded month by month, a month of round amounts froze the column as an integer, and the next month's `1234.56` was stored as `1234` with nothing to say so. The table's schema is now read once at the start of a run (every mode but `merge`, which already read it per batch) and each column of each batch is checked against it. Widening still passes — integers into a `double` column, any scalar into a `string` column (reported in `warnings`) — narrowing fails with a `DeltaWriteError` naming the column and the two types, never a value, and **before anything is written**. It also covers `overwrite` and `replace_where`, which keep the old column type too, and `merge`, where a float batch into an integer column used to be written with a warning that the commit "would probably refuse" it. A column the table holds as `decimal` or `date` must be declared in `write.column_types` or the run fails: it used to be coerced. **A source that has been silently truncating will now fail on its next run — that is the point; see `retype_columns` below.**
- **A type declared in `write.column_types` that differs from the one the table holds fails the run** instead of being coerced by delta-rs.

### Changed

- **The exponential backoff is dispersed by default**: each wait is drawn between half of the delay and all of it (it was exactly the delay), so sources started together by `run_sources` that meet a 429 at the same instant do not all come back at the same instant. The fixed half keeps a real delay. A server's `Retry-After` is never dispersed. `"retry": {"jitter": false}` restores the exact delay.

### Added

- **`write.column_types` accepts `double`.** A first batch of round amounts (`100`, `250`) creates an integer column; declared `double`, the column is a double from the first run. Integers, floats and numeric texts are accepted; a boolean, `nan`, `inf`, an unreadable text, and an integer beyond 2^53 (which a double would round — an identifier is a `string`) fail the run.
- **`retype_columns(target_schema, target_table, column_types, …)`**, exported from `flume_lib`: changes the type of columns of a table that already froze the wrong one (`double`, `string`, `decimal(p,s)`, `date`). Delta does not change a column's type by writing, so the table is rewritten in one atomic commit, with its lineage columns and partitioning kept; the previous version stays readable by time travel. Every value is checked in SQL **before** the rewrite and one that would not survive stops it with a count, never a value: unreadable text, a `decimal` that would be rounded, an integer beyond 2^53 going to `double`. A float is not converted to a `decimal` (its value is binary, so the conversion is a rounding) and a partition column cannot be retyped. To run between runs.
- **`log_runs` says what the run did.** It had seven columns and a run left no trace of its warnings, its cost or its position. It now also holds `warnings` (the `RunResult.warnings`, joined, NULL when there are none), `pages`, `retries`, `token_renewals`, `rows_inserted`, `rows_updated`, `duration_seconds`, `watermark_before`, `watermark_after`, `window_end`, `target_table`, `write_mode` and `lib_version`. A table created by an earlier version gains them at its next write (`schema_mode=merge`); its older rows have them NULL. The types are fixed in the library rather than inferred: a column that is NULL for the first runs (`rows_inserted` outside `merge`) would have been typed text by inference, and the integers that followed coerced into text without an error. A backfill that replaced nothing used to be visible only in the notebook that ran it; it is now in the lakehouse. The warnings are masked and capped like `error_message`, and `docs/security.md` says what that adds: a column named in a warning is a key of the JSON the API returned.
- **`RunResult.pages`, `retries`, `token_renewals`, `duration_seconds`.** `pages` is the data responses received, `retries` the requests replayed (network error, `429`, `5xx`, a retryable application error, the replay after a token renewal), `token_renewals` the tokens obtained again after the first.
- **`on_progress(pages, rows)`** on `run_source` and `run_source_windows`: called after each page with the pages received and rows read so far. A run of an hour used to give no sign of life; the only way to diagnose a slow one was to rerun it in dry-run. `rows` counts what the source has given, not what is written. A callback that raises does not fail the run: it is dropped and `warnings` says so once, without quoting the exception. A `KeyboardInterrupt` from it still stops the run, which is logged as `failed`.
- **`run_sources(configs, …)`**, with `SourcesResult` and `RunSourcesError`, exported from `flume_lib`: the loop every notebook rewrote around `run_source`, written once. Results come back in the order given; a failing source never stops the others (`run_source` never raises), unless `stop_on_failure=True`, in which case no source starts after the first failure and the unstarted ones are named in `skipped`; `max_workers` runs sources in parallel threads (default 1: one after the other); `on_progress(source_name, pages, rows)`. `SourcesResult.summary()` is a total and a line per source, and `raise_for_failures()` raises `RunSourcesError` — carrying the whole outcome — if a source failed or was skipped, because a Fabric pipeline sees a notebook fail only by the exception that ends it. The arguments are checked before the first request: a missing or duplicate `name` (two sources would share one watermark and one lock) and, with `max_workers > 1`, two sources writing the same table (their commits would conflict) are a `ValueError`. An invalid *source* stays a failed run, not an exception.
- **A Delta commit that loses to another writer is replayed.** It wrote nothing, so replaying is safe, and the table is read again first. Measured on the installed stack: eight writers creating one table at once, six commits refused with `Failed to commit transaction`. The first run on a fresh lakehouse made most of a group of sources fail on the three technical tables they all create (`log_runs`, `watermark`, `run_locks`) — with `run_sources`, but equally with two notebooks started together. Up to 6 attempts with a growing random pause; applies to appends, replacements and `merge`. A write that loses every time fails with an error saying another writer kept committing.
- **`max_requests_per_second`** spaces the requests of a run. Only the 429 after the fact was handled, and on an API with strict governance it is the crossing of the limit that gets a client banned. At most that many requests start per second, the first at once; every attempt counts, replays included; idle time is not banked, so a pause is not followed by a burst. The wait counts against `max_run_seconds`: a request whose turn would fall past the deadline fails the run at once instead of sleeping until then. The counter belongs to a run, so sources running in parallel each have their own. Token calls are not throttled.
- **`retry.jitter`** (default `true`).
- **`proxy` and `ca_bundle`.** Behind a corporate proxy a run failed either because the proxy was not reached or because it re-issues certificates with its own authority. `proxy` is an `http(s)://` URL applied to the data calls **and** the token calls (the IdP is behind the same proxy); a proxy with a login gets the whole URL as a secret reference, since a literal `user:password@` is refused, and the resolved URL is masked like any secret. It is handed to each request rather than set on the session, because `requests` lets `HTTPS_PROXY` override a session's proxies. `ca_bundle` is the path of a PEM file to trust; a path that is not a file fails the run before any request (`NetworkConfigError`). There is still no option to disable certificate verification.
- **`compact_data_tables(tables, …)`**, exported from `flume_lib`: `OPTIMIZE` and, with `vacuum=True`, `VACUUM` on data tables. A run writes at least one file per batch, and `replace_where` / `overwrite` leave the files they replace on disk; only the three technical tables had a maintenance function. It reports `files_removed` and `files_added` per table (and `files_vacuumed`), changes no row, and refuses a `retention_hours` under 168 as Delta does. A table that does not exist is a `ValueError` raised before any table is touched, unlike `compact_technical_tables`: on a data table that is a typo. The library still never compacts or vacuums by itself.

### Documentation

- `docs/configuration.md`: "Following a run", "Running several sources" (with "Concurrent writers"), "Request rate", "Proxy and certificates", and the paragraph on `compact_data_tables` where the page used to say nothing compacts your data tables, the new `RunResult` fields and the full `log_runs` column list; `docs/security.md` on what `log_runs.warnings` adds. The agent cookbook's notebook skeleton ends with `run_sources(...)` and `raise_for_failures()`.
- `docs/configuration.md`: "The table's types are a contract", and a `double` row in "Typed columns". The paragraph that said a type change between runs was a `SchemaMismatchError` at commit is gone — it was wrong (measured: nothing is raised).

## [0.19.0] — 2026-10-24

A hardening release. A code audit read the library the way an attacker, a tired operator and an AI agent would, and what it found is fixed here: configuration that was trusted too much, text from a remote API that reached a table everyone can read, runs that left no trace, limits that `requests` does not provide, and a supply chain that resolved its dependencies on release day. Each point was reproduced before it was fixed. The documentation was rewritten, and is now partly tested.

**Before upgrading**, check the six breaking changes below against your configurations: a source that used a literal secret, a plain `http://` URL or an unusual name will fail validation at the start of its run, before any request.

### Changed — breaking

- **A literal secret in the configuration is refused.** `auth.token`, `auth.key`, `auth.password`, `auth.client_secret`, the OAuth 1.0a `consumer_secret` / `token` / `token_secret`, `token_endpoint` `body` / `headers` entries whose name looks like a credential (`secret`, `passw`, `token`, `api-key`, `credential`, `authorization`, `signature`), and top-level `headers` of the same kind now require a reference (`{"env_var": …}` or Key Vault) or the legacy `*_env_var` form. Validation accepted `{"type": "bearer_token", "token": "sk-live-…"}` in silence, although the documentation said secrets never sit in the configuration. The error names the field and never repeats the value. **`"allow_literal_secrets": true` restores the previous behavior.**
- **`base_url` and `auth.token_url` must be `https://`, without embedded credentials.** Plain `http://` is refused except towards `localhost`, `127.0.0.1`, `[::1]` and `*.localhost`; `"allow_insecure_http": true` accepts a trusted network. `https://user:password@host` is refused whatever the scheme, as are non-`http(s)` schemes and relative URLs.
- **`next_link` no longer follows a page URL outside the origin of `base_url`.** The URL comes from the API and the request that follows carries the session's credentials: a compromised endpoint could name any host and receive them. A URL on another scheme, host or port fails the run before the request, naming the host. `pagination.allowed_hosts` declares a legitimate second host (CDN, regional endpoint); a downgrade from `https` to `http` is refused even towards a listed host. Microsoft Graph's `@odata.nextLink` stays on `graph.microsoft.com` and is unaffected.
- **A data response above 100 MiB fails the run.** `max_response_bytes` defaults to 100 MiB; such a response used to be loaded whole. Raise it, or paginate.
- **The dependency floors are raised to the versions that were actually tested: `arro3-core>=0.8` and `deltalake>=1.3.2`**, with a ceiling at the next major version for every dependency (`requests<3`, `tenacity<10`, `deltalake<2`, `arro3-core<1`). CI always installed the latest versions, so the old floors (`arro3-core>=0.5`, `deltalake>=1.0`) had never been tried: installing them showed that `arro3-core` 0.5 panics reading a table back (so reading a watermark fails), 0.6 fails 11 to 18 tests, and `deltalake` before 1.3.2 fails at least one test (a refused `replace_where` is no longer translated into its explanation; 1.2 fails two more, not investigated). **A `pip install` with an older version now resolves to a newer one**, or fails if something else pins it. A new job, `minimum-versions`, installs each floor on Python 3.10 and runs the suite.
- **Validation is stricter on names.** Every key that designates a field or a parameter — `items_field`, `record_field`, the `*_param` keys, `key_field`, `incremental.field`, `param_name`, `placeholder`, the `token_endpoint` JSON paths — must be a non-empty string (`null` still means "not given"), `params` must be an object, and a `token_endpoint` `body` or `headers` must be an object. Each of these would have failed at the first request or crashed validation. Compared with the previous validation on 60 000 randomly mutated configurations, 287 turned from accepted to refused, all of these kinds.

### Added

- **`write.column_types`** — `decimal(p,s)`, `date`, `string` imposed on named columns, in every write mode. Amounts were inferred as `double`, dates stayed text. A value that does not fit **fails the run**: Arrow's cast does not — it returns a null for an unreadable text, an exponent form or an overflow, with no error, which for an amount is a silent loss. Values are therefore validated in Python first; more decimals than the scale are refused rather than rounded; the error names the column and the record position, never the value. `timestamp` is not offered (arro3's cast needs the system tz database).
- **`max_run_seconds`** (opt-in), and a streamed read of every data response. `timeout_seconds` only bounds the silence between two bytes, so a server sending one byte every 50 s held a request open indefinitely. A `Content-Length` above `max_response_bytes` is refused unread, a body without one is cut off when it passes the cap (decompressed bytes count), and the run deadline is rechecked after every chunk and before every request. The body of a `4xx`, which was read whole to quote 500 characters, is now read for 16 KiB. Data calls only; the token calls are unchanged.
- **`single_instance`** and **`lock_ttl_seconds`**: an advisory lock per source, in a new technical table `run_locks`, so that a second run of a source already being loaded fails at once with `RunLockedError` instead of duplicating the window. Taken in two steps (read, write, read again) because Delta offers no conditional create: two runs cannot both pass, two simultaneous ones may both be refused. It expires after `lock_ttl_seconds` (default 6 h) so a dead run does not block the source forever, and is released on success, failure and interruption. Off by default. `validate_config` requires the lock to outlive `max_run_seconds`.
- **`compact_technical_tables()`**, exported from `flume_lib`: prunes `watermark` to the latest row per source, drops `run_locks` rows expired for over a day, merges the small files of `watermark`, `log_runs` and `run_locks` (one per run until now), and optionally vacuums. `log_runs` is compacted, never pruned. To run between runs, not during one.
- **`auth.urlencode_credentials`** (with `client_auth: "basic"`) form-urlencodes the id and the secret as RFC 6749 §2.3.1 specifies. Off by default: some IdPs read the header undecoded and a default would break working configurations.
- **`scripts/audit_dependencies.py --requirements <lockfile>`**, which audits every pinned version of a lockfile.
- **The error message of a run is capped at 2 000 characters** (`MAX_RUN_MESSAGE_CHARS`), whatever its content. The existing caps bound each remote source of text; this one bounds their sum, which is what is stored.
- **A warning when the lakehouse path was not resolved to an ABFSS URI** — writes through the local mount fail with `os error 1`, which did not say why.

### Fixed

- **Credentials in a URL no longer reach `log_runs`.** `safe_url` stripped the query string but kept the `netloc`, so `https://user:password@host/…` was copied verbatim into an error message.
- **An API that echoes a credential back can no longer put it in `log_runs`.** The library resolves every secret itself, so it can recognise them: values read from an environment variable or Key Vault, tokens obtained from an IdP and the Base64 form of a Basic header are remembered, and replaced by `<redacted>` (raw and percent-encoded) in `RunResult.error_message`, `RunResult.warnings` and the `log_runs` row. Masking happens before truncation, so a secret cut by the cap leaves no readable fragment. Values under 6 characters are not masked.
- **The body of a failing token endpoint is compacted** like that of a failing data call (whitespace collapsed), instead of spending its 500 characters on line breaks.
- **A token with a short lifetime is no longer fetched again before every request.** The renewal margin was a fixed 60 s: a token announcing 30 s was expired on arrival. The margin is now 10 % of the lifetime, at most 60 s. A lifetime of zero or less is treated as unknown.
- **An interrupted run leaves a trace.** `KeyboardInterrupt` and `SystemExit` were not caught, so a cancelled notebook wrote no `log_runs` row although batches — and, with `checkpoint`, the watermark — were already committed. The run is logged as `failed` with the rows really written, the session is closed, and the interruption is raised again. Ordinary errors are unchanged: they still never raise.
- **`validate_config` only raises `ConfigError`.** Mutating 150 000 configurations at random found seven places where a malformed value escaped as `TypeError` or `AttributeError` instead (a list or object as `auth.type` / `pagination.type`; a number or `null` as `params`; `incremental: null`; a `token_endpoint` `body` or `headers` that is not an object; a number or list as `pagination.key_param`). They are fixed at the source, not caught. A test mutates 6 000 configurations on every run and fails on anything but `ConfigError`.
- **A block set to `null` means the block is absent**, consistently: `incremental: null` passed validation and then crashed `run_source`.
- **The weekly vulnerability audit now checks the versions that ship.** The `audit` job ran `pip install .` and audited whatever that resolved *today* — the newest versions `pyproject.toml` allows — while the offline bundles, and any lakehouse that froze an older batch, carry the versions pinned in `requirements/runtime.txt`. A CVE published against a pinned version could therefore stay invisible for as long as a newer, clean version existed. The job now audits the lockfile. Exit codes are unchanged: 1 for a known vulnerability, 2 when the check could not run.

### Changed — supply chain

- **The offline bundle is built from a lockfile with hashes.** `requirements/runtime.txt` (one universal file, produced by `uv pip compile --universal --generate-hashes`) holds the full closure — one version and every published digest per package. `build_fabric_wheels.py` downloads with `--require-hashes --no-deps`, so a file that is not the one reviewed stops the build; on Linux it then installs the library from the bundle alone, offline and dry, to prove the closure is complete. The versions used to be resolved on release day.
- **The build tools are pinned with hashes** too: `build` and `hatchling` come from `requirements/build.txt` and the wheel is built with `--no-isolation`; the release used to let `build` download an unpinned `hatchling`. `scripts/build_fabric_wheels.py` gains `--no-isolation`. The CI job `lockfile` checks both lockfiles.
- **GitHub Actions are pinned to commit SHAs**, with the version in a trailing comment, and `.github/dependabot.yml` keeps them, the `pyproject.toml` bounds and the lockfiles current.
- **Releases are signed.** The `publish` job attests the wheel and the bundles (build provenance, Sigstore): `gh attestation verify <file> --repo Y0hannH/flume-lib`. This step only runs on a tag, so this is the first release to exercise it.

### Changed — internals and CI (no behavior change)

- **`validate_config` is split by section** (it had 86 branches) and **`run_source` is shortened**, with a `_Progress` record so that a run that breaks halfway still reports the rows and the watermark it really reached. The order of the checks is unchanged: verified against the previous version on 20 000 randomly mutated configs, with no difference in outcome or message.
- **The 17 `mypy` errors are fixed**, and CI gains `mypy`, `bandit` (medium severity and above), a 95 % coverage floor (coverage is 98 %, it was 96 %), a `ruff` complexity cap of 15, and a Windows job. They are separate jobs so the `test (3.x)` check names stay as they were.
- `scripts/gen_key_index.py` feeds both cookbooks; `scripts/check_readme_shas.py` reads the SHA table from `docs/install.md` (it keeps its name, and so does the `readme-shas` CI job).

### Documentation

- **The README is rewritten for a person deciding whether to use the library** (327 lines to 87), and its "Out of scope" list is gone because it was wrong: it said row-level upserts were not supported, and `write.mode: "merge"` has existed since 0.18.0.
- **`docs/agent-cookbook.md`**, a cookbook written for AI agents and linked from the first lines of the README: rules, public API with exact signatures, Fabric notebook facts, a notebook skeleton, a decision procedure from an API's documentation to a config, thirteen complete configs, the `RunResult` fields, every `error_message` prefix with its cause and action, and a key reference generated from the validator. It is **tested**: `tests/test_docs.py` validates every complete config, executes every Python block against the real function signatures, and checks every relative link and anchor of the README and `docs/`.
- **`docs/install.md`, `docs/development.md` and `docs/README.md`** take the technical sections out of the README.
- **`docs/security.md` is brought in line with the code and the repository**: it counted three values coming back from a response and listed four, still called the next-page URL "only the API's own honesty", described the bundles as "resolved at release time", and said secrets "never" appear in error messages where the guarantee is masking. It now states what the repository's rulesets do and do not enforce (no required review or checks; anyone who can create a `v*` tag starts a release). `tests/test_security_notes.py` ties it to the code: the quoted numbers equal the constants, every workflow action is pinned by SHA, the release is attested, the lockfiles carry hashes.
- **Stale statements corrected** in `configuration.md` and `cookbook.md`: tokens obtained once per run, data written once at the end, a fixed 60 s renewal margin, simultaneous runs undetectable, error messages in French.
- `docs/configuration.md` measures `merge` on a 1 M-row table: one batch rewrote every file (950 000 rows copied), so its cost follows the table, not the batch. Local filesystem only; OneLake not measured.

## [0.18.0] — 2026-10-23

Incremental loading made safe for APIs filtered by a window of dates, where the date the server filters on is not a field of the response — a report endpoint taking `Date_From` / `Date_To` is the typical case. The watermark was derived from the data returned, and on such a source the data is only an approximation: an outlier row could move it past a stretch of time that was never requested, a window with only boundary-day rows made no progress, and a lower value silently lowered it. Everything new is opt-in except the first fix below, which has an opt-out.

### Fixed

- **The watermark no longer moves backwards (behavior fix, on by default).** `_BatchWriter` never received the value `run_source` had read, so it wrote whatever maximum the run had seen. A run whose largest `field` was lower than the stored watermark lowered it, and the next run reloaded — and in append mode duplicated — everything in between. The stored value is now the baseline of every write: a candidate is written only if it is strictly ahead. The comparison is typed, because the `watermark` table stores text while the maximum of an integer field is an integer, and comparing them raised `TypeError`, which the old guard read as "not a regression" — i.e. never guarded. Dates (`yyyy-MM-dd`) compare as dates, other texts lexicographically, a number and a numeric text as numbers. Two values that cannot be compared are not written and the run says so in `RunResult.warnings`. The sort check of `checkpoint` is unaffected: it compares batches with each other, not with the previous run. **`"incremental": {"allow_regression": true}` restores the old behavior** for a field that legitimately goes backwards.

### Added

- **`incremental.window` and `incremental.advance`, to follow the window that was requested rather than the rows that came back.** `window` is `{"upper_param", "upper_value"}`: the upper bound the request carries, which must be a key of `params` with that exact value (validation refuses a bound that is sent but not followed). `advance` says what the watermark becomes: `field_max` (default, unchanged), `field_max_capped` (`min(max(field), upper_value)`, so one row dated beyond the window can no longer carry the watermark past an interval nobody requested), or `upper_bound` (the window's upper bound on success, with rows, without rows, with a null `field`). `upper_bound` is still committed after the data. With `checkpoint`, batches commit the capped maximum and the bound itself is written once the whole run has succeeded. At run time `upper_value` must be at least the watermark the run starts from, or the run fails before its first request. `field_max` on a window is documented as unsafe rather than removed.
- **`RunResult.watermark_before`, `watermark_after`, `window_end`.** With an inclusive lower bound the boundary-day rows come back on every run, so `rows_loaded > 0` says nothing about progress: a caller looping on it never stopped. `watermark_before` is where the run started (the stored value, or `initial_value` on a first run), `watermark_after` where the next one will start; equal means the run did not advance the source. After a failed run `watermark_after` is the last value actually committed. `window_end` is the upper bound sent. All `None` without `incremental`.
- **A warning when an incremental append run loads no row**, and **`fail_on_empty`** (top level, default `false`) to make it an error — raised before the watermark moves, so an `upper_bound` is never written for a window the API answered "nothing" to. Runs without `incremental` are unchanged: a full reload of an empty reference table is ordinary.
- **`run_source_windows(config_factory, until, max_span_days, max_iterations=1000, …)`.** The loop every caller rewrote: read the watermark, `window_end = min(until, watermark + max_span_days)`, run, stop at `until`. It raises `WindowRunError` — which carries the `RunResult`s so far — when a run fails, when a run succeeds without advancing the watermark (an endless loop turned into an error), or when `max_iterations` is exhausted. It swallows nothing and returns the list of results.
- **`incremental.lookback`**, in days, for events recorded late with a date earlier than the watermark: the value sent is `watermark - lookback`, the value stored is untouched. Date watermarks only (a timestamp fails the run rather than guess a timezone), `initial_value` is not shifted, and the lower bound stays inclusive — an exclusive one would miss rows posted later on the boundary day.
- **`write.mode: "merge"`**, with `merge_keys` and `when_matched` (`update`). An object that reappears changed — an invoice that gets paid, in a different window — is updated in place instead of appended again; `replace_where` could not do it, because the date the API filters on is not a column of the table. Built on delta-rs `MERGE` (`update_all` / `insert_all`): rows incoming in one batch with the same key are collapsed first, the last winning, since delta-rs refuses a merge where several source rows match one target row; the table is created by the first batch through the usual write path; existing columns keep the table's type; new columns are added; `_flume_run_id` and `_flume_ingested_at` are refreshed on updated rows; a record without a value for a key fails the run before anything is written. Idempotent, hence — unlike `replace_where` and `overwrite` — compatible with `checkpoint`. `RunResult.rows_inserted` and `rows_updated` carry delta-rs's counts; `rows_loaded` still means rows processed.
- **The watermark helpers are public.** `read_watermark`, `write_watermark`, `reset_watermark` and `resolve_lakehouse_tables_path` are exported from `flume_lib`. `read_watermark` and `write_watermark` default `lakehouse_tables_path` and `schema` to the values `run_source` uses and resolve the path the same way, so they reach the table the run wrote to without importing private helpers; the positional order is unchanged, which is why `source_name` is checked at call time rather than made required by the signature. `reset_watermark(source_name, schema=…, storage_options=…, lakehouse_tables_path=…)` deletes that source's rows only and returns how many — the cookbook used to show a `DeltaTable.delete` with a hand-built predicate, where forgetting it emptied the table for every source. The `watermark` table stays append-only: an upsert would make two sources committing at once conflict.

### Documentation

- `docs/configuration.md`: "The watermark only moves forward", "Reading the source by window", the `merge` mode, the new `RunResult` fields. `docs/cookbook.md` section 4 now uses the public functions, and a new section 4.3 is the recipe for date-window APIs whose filter date is not a response field. The key index is regenerated; `scripts/gen_key_index.py` learns the `incremental.window` sub-block and proves the new requirements.

## [0.17.0] — 2026-08-28

A `4xx` said that it had failed, never why. The response body — the only place an API explains an error it will not replay — was not read.

### Changed

- **A `4xx` now says what the API objected to.** The message read `HTTP 400 on https://api.test/items` and stopped there: the status, the path, nothing else. But a client error is not retried — it is a permanent verdict on the request — and the only place the API explains that verdict is the response body, which was never read. Diagnosing a `400` therefore meant leaving `run_source` and replaying the call by hand with a patched session, for a source whose URL, auth and body the library had just built. The body is now appended to the message, whitespace collapsed, capped at the 500 characters that already bound the application errors of a `200` — the same reasoning, applied to the case that had been left out. Statuses that *are* retried (`429`, `5xx`) are unchanged: they carry no verdict to read, and their body would be stored once per attempt. The URL keeps its query string stripped; what is new in `log_runs` is the body, and `docs/security.md` says so — an error response often quotes the request it rejected, so a filter sent in the body can come back in the table.

### Fixed

- **The `%pip install` pins name the version being released.** The 0.16.0 release commit bumped `pyproject.toml` and `__init__.py` but not the pinned versions in the README and the eight `examples/`, which still read `flume-lib==0.15.0` — step 1 of the release procedure, and the reason it insists these belong to the release commit: the tagged tree tells readers to install the previous version, and so does every artifact built from it. They are on 0.17.0 here.


## [0.16.0] — 2026-08-27

A full audit of the library, and what it turned up. Two silent data-loss paths, one credential leak into a table the whole lakehouse can read, one guard that failed legitimate runs, and a conversion loop asking the same question six million times per batch. Nothing here is a new feature; everything here is something the code claimed and did not do.

### Fixed

- **The query string of a URL no longer reaches `log_runs` on a network error.** `_safe_url` stripped it from the messages the library writes — and `docs/security.md` stated the guarantee without qualification — but a `ConnectionError` is raised by urllib3 *before* the library regains control, and copies the requested URL into its own message: `Max retries exceeded with url: /items?api_key=SUPERSECRET&page=1`. That message became `RunResult.error_message` and was persisted into a Delta table readable by everyone with lakehouse access, which is precisely the audience `_safe_url` exists to keep it from. Every `requests` exception raised by a call is now rebuilt with its query redacted, looked for in the URL requests actually prepared, in the URL rebuilt from `params=` (an early failure carries no prepared request), and in the URL requested. The exception **type** is preserved, because the type is what decides whether the request is replayed — turning a `ConnectionError` into an `AuthError` would fail a run on a transient network incident. `token_url` now goes through the same stripping in the two auth messages that copied it verbatim.
- **Auth headers no longer follow a redirect off the original origin.** `requests` strips only the literal `Authorization` header when a redirect changes host; an `api_key_header` (default `X-API-Key`), or any `bearer_token` carried by a custom `header_name`, was re-sent to wherever a `302` pointed. `docs/security.md` scoped this risk to `next_link` on the grounds that the other strategies "only ever call `base_url`" — true of the URLs the library builds, irrelevant to where the requests end up, since it is the server and not the configuration that decides to redirect. The session now drops every header it set for authentication as soon as the redirect leaves the host, or downgrades `https` to `http`. Headers from `config['headers']` are untouched: validation already requires them to be literal, non-sensitive strings.
- **An API that caps the page size below the requested `limit` no longer truncates the load.** `paginate_offset` ended on the first page shorter than `limit`, which is right when the API honours the size it was asked for and silently wrong when it does not: `limit: 1000` against an API capping pages at 100 read **one page, 100 rows**, and the run was marked `success` on a source holding millions. The two cases are indistinguishable from a single page — a 100-row cap and a 100-row source return exactly the same thing — so the library now spends one more request to separate them, and only while the doubt exists: a full page already seen proves the size is honoured, which is the common case and costs nothing extra. When the cap is real, pagination continues at the size actually served and the run reports it in `RunResult.warnings` rather than failing; the data is complete, only the config is optimistic. The same rule now covers `keyset` and `page`. `paginate_offset` also advanced by `limit` rather than by the rows received, so a capped API made it skip the difference on every page; it advances by what was served.
- **A column frozen to text by an all-null first batch is no longer silent.** A column with no non-null value in its first batch is typed text for want of anything better — that rule stands. What did not hold was the consequence: the type went into `known_types`, later batches conformed, the values were converted, the Array was built without error, and `fallbacks` came back empty. A batch of `{"amount": None}` followed by a batch of `10.5` and `20` wrote `'10.5'` and `'20'` with nothing reported, and the text type was then frozen in the Delta table. This is the silent degradation the type inference was rewritten to remove, taking the one path where the fallback succeeds. The type is deliberately **not** recomputed — retyping the column would break the commit, and every later run with it, since the table already carries the text type. Reporting it is what was missing. Batches still all null say nothing, a genuinely textual column says nothing, and an int-to-float widening says nothing.
- **The repeated-page guard no longer fails legitimate runs.** It compared `repr(record)[:200]` for the first and last record of a page, so two genuinely different pages of equal length collided as soon as a verbose field preceded the identifier in the JSON key order — a record whose `description` holds 300 characters truncates identically whatever its `id`. The run then died on "the source is not advancing". The fingerprint is now a blake2b digest over the full repr of the first and last record. Still first and last rather than the whole page: what the guard looks for is an API re-serving the same page, and it re-serves it whole.
- **The OAuth1 `realm` is escaped before it reaches the header.** It travels in a quoted-string and stays out of the signature (RFC 5849 §3.5.1), but was interpolated raw: a double quote in an account identifier closed the string early and the server read a truncated realm. It is escaped per RFC 9110 §5.6.4, and a realm carrying a control character is refused at construction with a message naming the key, rather than by urllib3 with one that does not.
- **The session is closed when the run ends.** `_build_fetch_page` opened a `requests.Session` and nothing closed it, so a notebook iterating over sources left one connection pool per run alive until the garbage collector got to it. It is now closed in a `finally` covering the whole run.

### Changed

- **Numeric configuration values are validated, not just their key names.** `retry` was checked for unknown keys and nothing else, and `timeout_seconds` was not checked at all: a `"timeout_seconds": null` passed validation, reached `requests` as `timeout=None`, and parked the notebook forever — with no timeout, so none of the retries that should have followed ever happened. One helper now covers `batch_size`, `timeout_seconds`, `auth.timeout_seconds`, the three `retry` keys, and the pagination bounds `limit`, `page_size` and `start_page` alongside `max_pages` and `max_rows`. Zero stays valid where it means something — `max_retry_after_seconds` disables the server-dictated wait, `start_page` is right for an API indexed from 0 — and is refused everywhere else, as are booleans, which are `int` in Python and would silently become 1. Existing messages are unchanged.
- **`records_to_table` is about four times faster.** Two independent costs, both in the wrong dimension. Column names were gathered with a membership test over a list, scanning it once per key of every record: on a 50 000-row batch that loop alone took 0.13 s at 20 columns, 0.90 s at 60 and 3.05 s at 120, before any conversion started. And the per-value normalization compared the Arrow type against `string()` then `float64()` for **every value** — comparisons that cross the Python/Rust boundary at 0.65 µs each, two per value, about 11 of the 13 seconds of a 120-column batch spent answering the same two questions six million times. A `seen` set beside the list gives order and lookup both; `_normalizer` answers the type questions once per column and returns the closure that does the work. Measured end to end on 50 000-row batches: 11.7 s to 2.5 s at 120 columns, 5.9 s to 1.4 s at 60, 1.3 s to 0.3 s at 20. Column order and results are unchanged.

### Documentation

- **`docs/security.md` no longer claims properties the code stopped having.** "Writes are append-only Delta commits; the library never deletes or overwrites tables" has been false since the `write` block landed — `"mode": "overwrite"` empties the target table — and the document elsewhere states that anyone able to edit the configuration can redirect a token to a host they control. A reader taking the append-only line at face value would conclude that the same person could not destroy data. They can; the section says so, and names Delta time travel as the recovery path. "Auth failures (401/403) fail immediately and are never retried" contradicted the token renewal the library performs on a 401, now stated with its bound: one renewal, one replay, per page. The `next_link` warning gains the distinction it was missing — building a URL is not choosing a destination — and the watermark's SQL quoting is recorded as verified against DataFusion rather than assumed.
- **`docs/configuration.md`** documents the confirming request on a short first page, and the all-null column typed to text.

## [0.15.0] — 2026-08-26

One pagination signal the library could read from a header and not from the body — which left the most ordinary page-number envelope of all relying on a heuristic that truncates.

### Added

- **`pagination.total_pages_field`, to read the total page count from the response body.** The `page` strategy could be told to trust a total only when it arrived in a *header* (`total_pages_header`); an API returning it in the JSON — `{"pagination": {"current_page": 1, "total_pages": 4, "per_page": 50}, "bookings": [...]}`, the Rails/Kaminari envelope, and the shape of Winddle's API among others — had nothing to declare it with, and silently fell back to the stop-on-empty-or-partial-page heuristic. That fallback is wrong in two ways at once, and only the second one costs data: it spends **one extra call** to discover an empty page whenever the last page happens to be full, which is not free against a vendor quota counting every page as a call; and it reads a short *intermediate* page — what an API that filters server-side after cutting the page returns — as the end of the data, so the run reports `success` with a fraction of the rows. `total_pages_field` takes a dotted path into the body and gives the `page` strategy the same exact stop condition the header form already had. It is mutually exclusive with `total_pages_header`: declaring both would leave it unsaid which one decides, so validation refuses the pair rather than picking. Declared but absent from the response, or non-numeric, fails the run — once told to trust a total, the loop has no fallback, and quietly reverting to the heuristic would reintroduce exactly the truncation the option exists to prevent. A JSON `true` is refused too: `bool` is an `int` in Python, and would otherwise have passed for one page.

## [0.14.0] — 2026-08-25

An OAuth2 flow the library claimed to support and could not complete, and the reason the failure was unreadable. `oauth2_client_credentials` only ever sent the client credentials one of the two ways the standard allows — which made every IdP expecting the other unloadable, behind a 401 that named nothing.

### Added

- **`client_auth`, to put the client credentials in a Basic header rather than the form body.** RFC 6749 §2.3.1 defines both placements and *recommends* the header; the library implemented only the body, the form Entra ID uses. An IdP expecting `client_secret_basic` therefore received a request with no credentials in it at all — Cisco Umbrella and Cisco Secure Access among them — and answered **401, the same 401 as an expired secret**. Nothing in the config could move them: `oauth2_client_credentials` had no lever, and the only way through was `token_endpoint` with a pre-computed `Basic …` string stored in Key Vault, which puts a *derived* value in the vault and turns a key rotation into a base64 exercise. `"client_auth": "basic"` sends `Authorization: Basic base64(id:secret)` and leaves `grant_type` (and `scope`) alone in the body — the credentials go out once, never twice. `body` remains the default and the previous behaviour, and an unknown value is refused at validation rather than at the token call. The tell is in the vendor's own quickstart, not in its prose: a `curl --user '<key>:<secret>'` means `basic`.
- **The vendor's error message, in the exception.** Both token-fetching strategies raised on the status code alone — `oauth2_client_credentials: HTTP 401 on https://…` — which is the least informative moment to say nothing: a 401 from a token endpoint is misplaced credentials, an expired secret, a deactivated account or a wrong URL, and the response body distinguishes them where the status code cannot. It is now quoted after the URL, truncated to 500 characters so that an HTML error page does not land whole in `log_runs`. This is the diagnosis that a misplaced credential needed and did not have.

## [0.13.0] — 2026-08-25

One refusal lifted, and the reason it was worth two guards rather than one. Some APIs read their filter only from the body of a `GET` — the incidents endpoint of SolarWinds Service Desk among them — and the library made that source unloadable.

### Added

- **`allow_body_on_get`, to let a `GET` carry a body.** HTTP gives one no defined semantics and most APIs drop it silently, so the combination stays refused by default: the mistake is common, and a filter that vanishes in transit costs a full reload with nothing to show for it. The flag declares the exception for the APIs that do read one. It was refused in two places, and the second mattered more than the first: validation rejected `body` on `GET` with a clear message, but `_request` set only `params` on that branch and **dropped the body without a word** — anyone who worked around the first check would have sent an unfiltered request, reloaded the whole source, and been told nothing. The `GET` branch no longer short-circuits: once the exception is declared, a `GET` takes exactly the same paths as a `POST`, and `pagination.params_in` decides where parameters go rather than the method. Pagination therefore stays in the query string while the filter lives in the body, with nothing special to write. The rule had no test at all; it now has twelve, including one asserting that a config without the flag is rejected before any HTTP session is opened.

## [0.12.0] — 2026-08-25

Two changes reach code that already exists. Every message the library raises is now in English, which breaks anything matching on message text — the exception *classes* are untouched, and remain the supported way to branch on a failure. And the incremental watermark, until now reinjected exactly as it was read, can be converted before it is sent: the gap that made an API dating its records in a local offset while filtering in UTC impossible to load incrementally at all. The rest is documentation — a cookbook organised by what an API does rather than by what the library offers, and a key index generated from the source instead of from anyone's memory.

### Changed

- **Every message the library raises is now in English.** The exception text was French throughout — all 104 `raise` sites across the nine modules — while the README, `docs/` and the public repository were English, so a user followed English documentation and then got `ConfigError: pagination : 'page_size' doit être supérieur à 0`. The mismatch also reached further than the console: `error_message` is persisted in the `log_runs` Delta table, which means French prose was landing in the lakehouse for whatever reads it downstream. The three `RunResult.warnings` messages went with them — the empty-source notice under a replacing write mode, and the two column type-degradation notices — for the same reason, and because a run that reports an English failure and a French warning is worse than one that is consistently either. Wording, structure and the actionable second half of each message are unchanged; only the language is. **Code that matches on message text will need updating** — the exception *classes* are untouched, and remain the supported way to branch on a failure.

### Added

- **`incremental.normalize`, to reshape the watermark before it is sent.** The watermark makes a round trip — read from a record, sent back as a filter — and an API is free to disagree with itself about the format between the two. One that returns `2026-08-25T14:57:44.000+02:00` but only accepts `...Z` in its filter could not be loaded incrementally at all: the value was reinjected verbatim, and nothing existed to convert it, so the choice was to reimplement the whole watermark by hand in the notebook. `"normalize": "utc_iso"` converts it to UTC, `initial_value` included, so the first run and every run after it send the same shape; `none` remains the default and the previous behaviour. A value with no offset is read as UTC, the convention of `pandas.to_datetime(..., utc=True)` and the only one that does not make a run's bound depend on the timezone of the machine executing the notebook. A value that is not an ISO 8601 instant fails the run before the first HTTP call. Normalization applies only to what is sent: the watermark is still stored as the API wrote it, and the max of a batch is still taken over raw record values.
- **[docs/cookbook.md](docs/cookbook.md).** Everything was already documented, and finding it still meant reading. The material was organised by library concept — the auth types together, the pagination types together — while writing a config means taking five independent decisions whose answers live in five sections of two files, and nobody thinks "I need the `page` strategy": they think "the vendor returns the page count in a header". The cookbook is the missing axis: three tables mapping an observable property of an API onto the block to write, the two configs that cover most vendor APIs — a static token in a header, and a token fetched by a login call with a client id and secret — and a failure-prefix table for reading `RunResult.error_message`. It replaces nothing — `configuration.md` still explains *why*, the examples still teach — it is the entry point and the place to come back to.
- **A flat index of every configuration key**, with its block, whether it is required, and its default. That index is the half you want on the fourth source of the month, and the half most likely to rot: **[scripts/gen_key_index.py](scripts/gen_key_index.py)** generates it from the source rather than from anyone's memory. The keys come from `validation.py`, which is the authority — a key absent from those tuples is refused at validation. The defaults are read out of the implementation by AST, because that is where they live: `pagination_config.get("page_param", "page")` is the only honest statement of what `page_param` defaults to. The requirements written inline in `validate_config` — `cursor_field` once the type is `cursor`, `field` once `incremental.enabled` is true — cannot be introspected, so the script *proves* each one by building a valid config, removing the key, and demanding that validation object. A requirement that quietly disappears fails the generator instead of publishing a false line.
- **A CI job for it** (`key-index`), on the model of the SHA table check: `--check` regenerates in memory and fails if the page has drifted. Nobody regenerates a doc when adding a key, and a reference index that is wrong is worse than no index at all — it gets consulted instead of the source, and believed.

## [0.11.1] — 2026-08-25

One fix, and the reason it stayed invisible: resolving the default lakehouse to its OneLake URI had only ever been exercised where the notebook and its lakehouse share a workspace — the arrangement nobody thinks to question until a lakehouse is attached from somewhere else.

### Fixed

- **A default lakehouse attached from another workspace resolved to a path that does not exist.** The OneLake URI was assembled from `currentWorkspaceId` — the workspace of the *notebook* — and the id of the default lakehouse, which are two different workspaces as soon as the attached lakehouse comes from elsewhere. The resulting `abfss://<notebook_workspace>@…/<lakehouse_id>/Tables` points nowhere, and every run failed on the first read of `_delta_log` with a 404 that named neither the workspace nor what was wrong with it. The lakehouse's own workspace (`defaultLakehouseWorkspaceId`) is now preferred, `currentWorkspaceId` remaining the fallback for the common case where both coincide. Passing `lakehouse_tables_path` explicitly was, and remains, the way to target a lakehouse that is not the default one.

## [0.11.0] — 2026-08-25

The first release since 0.10.0 to change the library itself. Until now every write was an `append`, which made a backfill a one-shot operation: rerunning a monthly slice that had failed halfway added a second copy of its rows, and de-duplicating them by hand was the only way back. That mattered more since 0.10.0 made ingestion at-least-once. A run can now replace the window it loads instead of adding to it.

### Added

- **`write` configuration block.** `"mode": "replace_where"` with a SQL predicate replaces the matching rows of the target table with the run's rows (Delta's `replaceWhere`) — rerun the same configuration as often as you like, one copy of the window remains. `"mode": "overwrite"` replaces the table whole, for a reference table reloaded in full. `"partition_by"` sets the partition columns at creation. The default stays `append`, unchanged.
- **The replacement happens on the first batch only**; later batches of the same run append. Applying the predicate per batch would make the batches of one run erase each other, leaving a 300 000-row run with only its last 50 000.
- **A run that loads zero rows replaces nothing**, and says so in `RunResult.warnings`. An API that is down, a filter that is too narrow and a token missing a scope all answer "0 rows"; emptying a window on that signal would destroy data without anything having failed. The warning is there because the natural expectation is the opposite.
- **Delta write errors are explained.** delta-rs reports a predicate the written rows do not satisfy as `Invalid data found: N rows failed validation check` with a truncated table preview. It now arrives as a sentence naming the predicate and what it means — likewise for a predicate over a column the target table does not have, and for `partition_by` on a table already created without it.
- **[examples/write_modes.py](examples/write_modes.py)**: every write mode side by side — append, full overwrite, `replace_where` over a date window and over an id range, `partition_by`, a rolling window, what an empty source does, what a predicate that disagrees with its query does, and what a failed run leaves behind.
- **[examples/run_options.py](examples/run_options.py)**: the `run_source` parameters, which had no example of their own — dry runs, bulk validation, writing to another lakehouse or outside Fabric through `storage_options`, isolating the technical tables with `log_schema`, and reading `log_runs` back.
- **[scripts/check_readme_shas.py](scripts/check_readme_shas.py)** and a CI job for it: the README's SHA table is what makes the install-from-GitHub form usable, and a version missing from it is a version nobody can install without digging through git. v0.10.1 and v0.10.2 were both left out — the step existed in the release procedure and was forgotten twice, which is what happens to a step kept in someone's memory. Both rows have been added. The check knows a commit cannot contain its own SHA, so it ignores the tag being published and only asks from the next commit onwards.
- **`tests/test_delta_write.py`**: the first tests that actually commit to a Delta table. The rest of the suite mocks the write layer, which checks what the library asks of delta-rs but never what delta-rs does with it — and the whole value of `replaceWhere` is in the latter. Includes two `run_source` calls over the same window, asserting a single copy of the rows.

### Changed

- **Two examples renamed**, and every vendor name dropped from the repository along with them: `netsuite_suiteql.py` is now [examples/sql_over_rest_api.py](examples/sql_over_rest_api.py) and `shopify_graphql.py` is [examples/graphql_cursor_api.py](examples/graphql_cursor_api.py). Both describe an API *shape* rather than a product, which is what they always demonstrated — no library code was ever specific to either. Links in older CHANGELOG entries were repointed; the GitHub Releases already published still carry the previous wording.
- **The examples now cover every option of every block.** Filling the gaps added `timeout_seconds`, `max_rows`, `incremental.placeholder`, `incremental.checkpoint`, `retry.max_retry_after_seconds`, the `iso_date` and `any` value formats, the environment-variable form of every credential (including the historical `*_env_var` spelling), `oauth1` in its three-legged, two-legged and HMAC-SHA1 variants, `expires_in_json_path`, and the per-auth `timeout_seconds`.
- **Rejected at validation: `write.mode` other than `append` together with `incremental.checkpoint`.** Resuming mid-run would restart from the watermark and replace the window a second time, erasing what the interrupted run had already written into it. A backfill is replayed from the start of its window, not from its middle.
- **Rejected at validation: a `{placeholder}` inside `replace_where`.** The predicate is not templated — a marker would stay literal, match no row, and the run would replace nothing at all. Build the string in the notebook, one window per run.
- **`_delta.append_records()` is now `write_records()`**, taking `mode`, `predicate` and `partition_by`. Internal helper; `run_source` callers are unaffected.
- **[examples/sql_over_rest_api.py](examples/sql_over_rest_api.py)**: the monthly backfill slices are rerunnable, each replacing its own month. The transaction query now projects `trandate` through `TO_CHAR` as well — the library writes dates as strings, so a predicate over a display-format date would order `3/1/2026` before `3/10/2026` before `3/2/2026`, and replace a window other than the one loaded.

### Known limits

- A run that fails mid-way in a replacing mode leaves the window holding the batches it committed, the previous contents already gone. Delta keeps the prior version until it is vacuumed, and replaying the run rebuilds the window whole — which is what this mode is for. A source under `batch_size` never sees this: replacement and data land in one commit.
- No row-level `MERGE`. Replacement is per window, not per key.
- No `OPTIMIZE`, no `VACUUM`. A table written batch after batch accumulates small files, and replaced files stay on disk until vacuumed.

## [0.10.2] — 2026-08-24

**The library is unchanged** — `src/flume_lib` is identical to 0.10.0. This release closes the gap the 0.10.1 pipeline left open.

### Added

- **A release is gated on its own test suite.** CI and Release are separate workflows and Actions offers no `needs:` between workflows, so both now call one reusable workflow ([.github/workflows/tests.yml](.github/workflows/tests.yml)) that lints and runs the suite on 3.10, 3.11 and 3.12. Release runs it **against the exact ref it is about to publish**, before building a single batch. Until now the two workflows started in parallel on a tag push and the release verified the batches but never the code: a tag placed on a commit that had never passed CI would have been published all the same. Defining the steps once, rather than copying them into both workflows, is deliberate — two copies drift, and it is the Release copy that matters.

## [0.10.1] — 2026-08-24

**The library itself is unchanged**: `src/flume_lib` is identical to 0.10.0, so the installed package behaves exactly the same. What this release carries is the tooling around it — batch verification, an automated release pipeline, and a fix to the batch builder that was producing incomplete bundles for kernels other than the one it ran on.

### Added

- **`scripts/verify_wheels.py`**: verifies a wheel batch twice over — every file matches `SHA256SUMS.txt` (catches a truncated or corrupted transfer, no network required, so it runs on the lakehouse side) and every file matches the digest **PyPI publishes** for that name and version (catches an altered mirror or a substituted file). A wheel present but missing from `SHA256SUMS.txt` is reported too — it would be covered by no digest at all.
- **`scripts/audit_dependencies.py`**: queries [OSV.dev](https://osv.dev) for known vulnerabilities, either over the installed runtime closure or over a specific wheel batch. Exits non-zero when a vulnerability is known **and** when the check could not run — a check that did not execute is not a check that passed.
- **`audit` CI job**, on every push and pull request, and **every Monday morning**. The weekly run is the reason it exists: an offline install freezes its versions, so a CVE published after a release surfaces nowhere. Nothing in a deployed lakehouse announces that its `urllib3` became vulnerable last week.
- **Automated releases** ([.github/workflows/release.yml](.github/workflows/release.yml)): pushing a `v*` tag builds one offline batch **per Fabric kernel version** (3.10, 3.11, 3.12), verifies each — digests against PyPI, dependencies against OSV — and publishes the GitHub Release with the three zips and the wheel attached, using the CHANGELOG section as its notes. A failing check stops the publication. Runnable manually from the Actions tab for a tag that is already pushed.
- **`scripts/release_notes.py`**: extracts a version's section from the CHANGELOG. Exits non-zero when the section is missing — a release without notes is a release published without knowing what it contains.
- **[docs/security.md](docs/security.md) gains "Verifying a batch"** and "What these checks do not prove" — including that PyPI stopped signing packages in 2023, so a digest match proves the file equals what PyPI serves and nothing about whether what PyPI serves is sound.

### Fixed

- **A batch built for another Python version was silently incomplete.** `pip download --python-version` drives wheel tags and `Requires-Python` only — environment markers stay evaluated against the *running* interpreter. Building a 3.11 batch from a 3.12 machine therefore produced the right compiled wheels but dropped `typing-extensions`, which `arro3-core` requires below 3.12, and the offline install failed at the client with no earlier warning. `build_fabric_wheels.py` now defaults to the running interpreter's version and refuses a mismatch unless `--allow-marker-mismatch` is passed. The 0.10.0 batch published for 3.12 is unaffected — below-3.12 was the only version-conditional dependency, and it was correctly excluded.
- **The batch zip now carries its kernel version** (`…-fabric-wheels-py312.zip`). Two batches for two kernels were indistinguishable by name, and uploading one for the other only showed at install time.

### Documentation

- The release procedure now describes the automated workflow, and the offline verification to run after upload — the transfer is where a file gets truncated.

## [0.10.0] — 2026-08-24

Robustness pass on long runs. A source of a few million rows used to be an all-or-nothing bet: everything was accumulated in memory for a single write, the token expired mid-way, and nothing bounded a pagination that stopped progressing. The five changes below address that, and the type inference that silently turned a column of amounts into a column of text.

### Breaking

- **Ingestion is now at-least-once.** Records are written in batches of `batch_size` rows (default 50 000) instead of one write at the end of the run, so a failed run can leave partial data behind — where it previously left none. Rows of a run all carry the same `_flume_run_id`, so a failed run is identifiable and removable (`DELETE FROM … WHERE _flume_run_id = '…'`). This is the price of a run's memory no longer depending on the size of its source, and of a run that breaks on page 900 keeping the first 899.
- **`RunResult.rows_loaded` counts the rows actually written**, not the rows read. On a failed run it is no longer 0 but however far the run got — which is what makes it usable as a resumption point.
- **`append_records()` returns `(types, fallbacks)`** instead of `None`, and **`records_to_table()` returns `(table, fallbacks)`**. Internal helpers; `run_source` is unaffected.

### Added

- **`batch_size`**: rows buffered before each Delta write. A source smaller than one batch still produces a single commit, as before.
- **`incremental.checkpoint`**: commits the watermark after each batch instead of once at the end, so an interrupted run resumes where it stopped rather than replaying the whole window. Only correct on a source sorted by `incremental.field` — the library checks it, and a batch that goes backwards fails the run **before writing**, rather than advancing a watermark that would silently skip rows.
- **Mid-run token renewal** for `oauth2_client_credentials` and `token_endpoint`. Proactively when the endpoint announces a lifetime (`expires_in`, or the path given in the new `expires_in_json_path`), 60 seconds before expiry; reactively on a 401 otherwise, replaying the page immediately without backoff. Once per page: a freshly issued token refused again is not an expiry, and the run fails with the 401. Static credentials and `oauth1` are never renewed — their 401 is a configuration error.
- **`keyset` pagination**: each page is filtered by the key of the last record of the previous one (`id > last`). The cost of a page does not grow with its depth and nothing caps it — the only strategy that reaches the bottom of a table on APIs that bound the offset, 100 000 being a common ceiling. Requires a source sorted by the key, with unique values; the library verifies the key advances and stops instead of looping.
- **`pagination.params_in: "body_template"`**: for SQL-over-REST endpoints where the key belongs inside the query. Routing is **per param**: one whose `{placeholder}` appears in `body` is substituted there, every other one goes to the query string — so a SQL-over-REST source can carry the keyset key in its SQL *and* `limit` in the URL, which is where such endpoints expect it. Nothing is dropped in between. `value_format` is mandatory on the key — it comes back from the API, same rule and same reason as the incremental watermark — and the placeholder it names must exist in `body`, or the config is rejected.
- **`pagination.max_pages` / `pagination.max_rows`**: bounds on a run. Reaching one is an **error**, not a clean stop — truncating silently would produce a `success` run short of part of its data.
- **`RunResult.warnings`**: degradations a run survived. A `success` run can carry them; that is the point.
- **`py.typed`**: the library is typed, consumers can now use it.

### Fixed

- **Column types are inferred from all the values of a column**, not from the first non-null one. A column of amounts starting with an integer (`[10, 10.5]`) was inferred `bigint`, the Arrow build failed, and the fallback wrote the **whole column as text** — with no signal whatsoever. Integers mixed with floats now give a `double`.
- **The remaining text fallback is reported** in `RunResult.warnings` instead of being silent.
- **The types chosen by the first batch apply to the following ones.** Without this, batched writing could produce two incompatible schemas for the same table within a single run.
- **The max of the incremental field is computed before the batch is written.** A field with mixed types used to fail `max()` *after* the append, leaving rows behind a `failed` run with no watermark to cover them.
- **A page identical to the previous one stops the run.** An API that clamps an out-of-range page number and re-serves the first page has no natural stop condition; `offset` and `page` looped until the notebook timed out, memory climbing.

### Packaging

- **`arro3-core` is now a declared dependency.** `_delta.py` imports it directly; it only arrived through `deltalake`. The Fabric wheel set is unchanged — it already contained it.
- **CI** ([.github/workflows/ci.yml](.github/workflows/ci.yml)): lint and test suite on Python 3.10, 3.11 and 3.12 — the three Fabric kernel versions — on every push and pull request, then a wheel build checked for every module and the `py.typed` marker. A wheel installed offline from the lakehouse only reveals a missing module when a notebook imports it.
- **ruff** (E, F, W, I, UP, B) and pytest configured in `pyproject.toml`.

### Known limitations

- The no-regression check on `incremental.checkpoint` compares against the maximum seen **during the current run**, not the watermark stored at its start. An API that returns rows older than the stored watermark can therefore move it backwards — pre-existing behavior, unchanged.
- Warnings live in `RunResult` only; `log_runs` does not carry them.
- A column that changes type from one run to the next is still a `SchemaMismatchError` at commit time. Only within a run is the type stabilized.

## [0.9.0] — 2026-08-24

GraphQL APIs are now reachable without any endpoint-specific library code. The four additions below are generic; together they cover the `edges`/`node` connection convention every GraphQL API of this shape uses — see [examples/graphql_cursor_api.py](examples/graphql_cursor_api.py).

### Added

- **`cursor` pagination**, previously a stub. The next cursor is read from the response by dotted path (`cursor_field`) and sent back in `cursor_param`; the first request goes without one. `has_more_field` — the `pageInfo.hasNextPage` of GraphQL connections — takes precedence over the empty-page heuristic when present, because a heavily filtered connection can return an empty page in the middle of its results. Optional `limit`/`limit_param` for the page size (GraphQL: `first`).
- **Dotted paths and unwrapping in record extraction.** `items_field` accepts `data.orders.edges`; `record_field` unwraps each item (`node`), the shape every such connection uses. An `items_field` that resolves to something other than a list is now an explicit error instead of whatever came next.
- **`pagination.params_path`**: with `"params_in": "body"`, nests the pagination params under a dotted path of the payload instead of merging them at the root. GraphQL expects the page size and cursor inside `variables`, beside `query` rather than next to it. The branch is created if the body does not carry it.
- **`errors`**: declares the application-error envelope of APIs that report failures inside a successful HTTP response (`path`, `code_field`, `message_field`, `retryable_codes`), with defaults matching the GraphQL specification. Codes listed in `retryable_codes` are replayed under the `retry` policy — that is how cost-based throttling arrives when the API does not use a 429. A `Retry-After` header on such a response is still honored.
- **`template_paths`**: restricts `{placeholder}` substitution to the listed dotted paths of `body`. A body that uses braces for its own syntax cannot be scanned wholesale — a compact GraphQL query (`{orders{edges{node{id}}}}`) contains `{id}`, indistinguishable from a placeholder, and failed the run. A listed path must exist in `body`.
- **`examples/graphql_cursor_api.py`**: a commerce admin GraphQL API end to end — token in Key Vault, cursor connection, incremental on `updatedAt` through the API's search syntax, monthly backfill slices, and the scope caveat on older records.

### Fixed

- **`items_field` and `record_field` are honored without pagination** (`"type": "none"` or absent). A single-call source against a nested response previously fell back to probing `data`/`items`/`results`/`value` and failed.

### Documentation

- **[docs/configuration.md](docs/configuration.md) gains a GraphQL section**: the option-by-concept mapping, a complete source, the request bodies it actually produces, how to write the query so the injected variables land correctly, how nested selections are stored in Delta, and a table of common failure modes with their cause.
- **[docs/security.md](docs/security.md) gains "Values that come back from a response"**, covering the three values an API can influence the next request with — the watermark (filtered and format-checked), the cursor (passed as a discrete parameter, never concatenated), and the `next_link` URL. That last one is documented for the first time: `next_link` fetches whatever URL the response provides, on the authenticated session, so a hostile endpoint can redirect the next page to a host of its choosing and receive the auth header. Pre-existing behavior, inherent to the strategy, and not applicable to `offset`/`page`/`cursor`/`none`.
- **Application errors in `log_runs`** are documented as what they are: text written by the remote API, truncated, landing in a table readable by everyone with lakehouse access.

### Security

- Error messages coming from an API are truncated (3 errors, 500 characters) before reaching `log_runs`. A GraphQL error quotes the failing query in full; stored page after page, that turns a technical table into a copy of the request.

### Known limitations

- An `errors` block is **opt-in**. Without it, behavior is unchanged: a response carrying valid `data` alongside an `errors` entry — one field refused by a missing scope, typically — is still reported `success`, short of part of what was asked for. Existing sources are unaffected; new GraphQL sources should always declare it.
- Asynchronous bulk-export APIs remain out of scope: they submit a job, poll it and download a JSONL artifact, which does not fit the "one call, one page of JSON" model.

## [0.8.1] — 2026-08-22

Aucun changement fonctionnel : la bibliothèque installée est identique à la
0.8.0. Hygiène de release uniquement — inutile de redéployer en urgence.

### Fixed

- **`.gitattributes` normalise les fins de ligne en LF** dans le dépôt et dans la copie de travail. Sans lui, un fichier créé sous Windows restait en CRLF : la wheel construite sous Windows embarquait des modules en CRLF, celle construite sous Linux les mêmes en LF, et le lot de wheels n'était pas reproductible d'une machine à l'autre (vérifié sur la 0.8.0 : 4 modules sur 11 en CRLF). Sans effet à l'exécution — Python lit en universal newlines — mais le lot livré n'était pas comparable à sa source.
- **Procédure de release du README complétée** : mise à jour du CHANGELOG, ordre tag / commit du SHA explicité (un commit ne peut pas contenir son propre SHA), immuabilité des tags rappelée, et vérification du lot par `sha256sum -c` avant dépôt dans le lakehouse.

## [0.8.0] — 2026-08-22

### Added

- **`headers`**: fixed HTTP headers on every data call, for APIs that require a non-authentication header (`Prefer`, `Accept-Language`, tenant selectors). Literal strings only — a secret reference is rejected, credentials belong in `auth`. Auth headers are applied last and cannot be overridden.
- **`oauth1` auth type**: OAuth 1.0a request signing (RFC 5849, HMAC-SHA256/SHA1), with `realm` support. Unlike the other types the signature depends on the URL and query params of each request, so it is recomputed page after page — `build_auth()` now returns a `(headers, signer)` pair and the signer is installed on the session. Implemented on the standard library, no new dependency. Covers ERP token-based authentication and legacy OAuth 1.0a APIs.
- **Body templating**: strings in `body` and `params` may contain `{placeholder}` markers. Combined with `incremental.inject: "body_template"`, the watermark lands inside the request body instead of the query string — required for SQL-over-REST endpoints where the filter lives in the query itself. A placeholder with no matching variable fails the run; interpolated values are rejected if they contain characters that could change the structure of the query (`'`, `"`, `;`, `--`, `/*`, backslash, newline).
- **`incremental.initial_value`**: value used on the very first run, before any watermark exists. Applies to both injection modes.
- **`incremental.value_format`**: `any` (default), `numeric`, `iso_date` or `iso_datetime` — validates the watermark before it is used.
- **`Retry-After` is honored** on 429 and 5xx responses (delay in seconds or HTTP date), instead of the local exponential backoff. Capped by `retry.max_retry_after_seconds` (default 300). Retrying earlier than a server asked is what gets a client banned on APIs with strict governance.

### Security

- **`incremental.value_format` is required** with `inject: "body_template"`. The forbidden-character check only protects a placeholder inside quotes; a bare one (`WHERE id > {last_id}`) accepted `0 OR 1=1`, which contains none of them. An explicit `numeric` / `iso_date` / `iso_datetime` constrains the value to a shape with no room for syntax.
- **Query strings are stripped from URLs in error messages.** `raise_for_status()` produced a message containing the full URL, which is persisted in `log_runs` — a Delta table readable by everyone with lakehouse access. `RunResult.rows_loaded` still indicates how far a run got.

### Known limitations

- `oauth1` and HTTP redirects do not mix: the signature covers the URL, and `requests` replays the original `Authorization` header on a same-host redirect rather than re-signing, so the API answers 401. Point `base_url` at the final URL.

### Changed

- `build_auth_headers()` still exists but raises on `oauth1`, which cannot be expressed as a static header; use `build_auth()`.

## [0.7.0] — 2026-08-03

### Breaking

- **Configuration is now strictly validated.** Unknown keys raise a `ConfigError` instead of being silently ignored. A config that previously "worked" with a typo (`pagintaion`, `retrry`) or a stray key will now fail fast — which is the point: a misspelled optional key used to silently disable a whole feature (a typo on `pagination` meant a single API call and a run reported as `success` with most of the data missing). Run `validate_config(config)` over your existing sources before upgrading.
- **Written rows carry two extra columns**, `_flume_run_id` and `_flume_ingested_at`. Existing tables absorb them through `schema_mode=merge`; downstream `SELECT *` consumers will see them.

### Added

- **Lineage columns** on every written row: `_flume_run_id` (matches `RunResult.run_id` and the `log_runs` entry) and `_flume_ingested_at`. Makes it possible to trace a row back to its run, de-duplicate after a partial retry, or isolate the rows of a run to discard.
- **`validate_config(config)`** exported at package level, with `ConfigError`. Validates required keys, known types, per-type key sets, and required credential groups. Unknown keys get a "did you mean…" suggestion. Useful to check every source before a long batch.
- **POST (and PUT/PATCH) data endpoints** via `method` and `body`. `pagination.params_in` controls whether pagination and incremental params go to the query string (`"query"`, default) or are merged into the request body (`"body"`), covering search/reporting APIs that paginate inside the payload. `body_format` selects JSON or form encoding.
- **Dry-run mode**: `run_source(config, dry_run=True)` validates the config, really calls the API (so credentials and pagination are exercised too) and counts rows, but writes nothing — no data, no watermark, no `log_runs` entry. The first records are returned raw in `RunResult.sample`. Rows are counted without being accumulated in memory, so a dry run is safe on any source size.

## [0.6.0] — 2026-08-03

### Added

- `docs/security.md`: threat model, supply-chain posture, secret handling, vulnerability reporting.
- `LICENSE` (MIT) and a documented release procedure in the README.

### Changed

- Schema and table names from the configuration are validated before use in a path, blocking path traversal from a malformed or hostile config.
- `token_endpoint` rejects secret references in the body when `method` is `GET` (query params leak into server and proxy logs).
- All documentation translated to English.

## [0.5.0] — 2026-08-03

### Breaking

- **Schema-enabled lakehouses only.** Each source must declare `target_schema`; data is written to `Tables/<target_schema>/<target_table>`. Technical tables moved to a dedicated schema (`log_schema`, default `flume`).

## [0.4.0] — 2026-08-03

### Fixed

- **Delta writes in Fabric.** The local `/lakehouse/default/…` mount does not support the atomic rename required by the delta-rs transaction log commit, leaving tables without a valid `_delta_log` (`Operation not permitted (os error 1)`). The default path is now resolved to the lakehouse's OneLake ABFSS URI, authenticated with a storage token from `notebookutils`.
- Resolved secrets are stripped of surrounding whitespace — a trailing newline in a Key Vault secret produced opaque 401s.

### Added

- `storage_options` parameter on `run_source`, passed through to delta-rs for non-Fabric storage.

## [0.3.0] — 2026-08-03

### Added

- `bearer_token`: configurable `header_name` and `value_prefix`, for APIs expecting the token in a custom header.
- `page` pagination strategy: page-number iteration with the total page count read from a response header (`total_pages_header`).

## [0.2.0] — 2026-08-03

### Added

- **Secret references**: any credential can be `{"env_var": …}` or `{"keyvault_url": …, "secret_name": …}`, resolved at runtime via `notebookutils` in Fabric or `azure-identity` outside (extra `[azure]`).
- `oauth2_client_credentials` implemented — Entra ID service principals via `tenant_id`, any IdP via `token_url`.
- `token_endpoint`: token obtained through an arbitrary login call, extracted by dotted JSON path.

## [0.1.0] — 2026-08-03

Initial release: `run_source(config) -> RunResult` (never raises), `bearer_token`/`api_key_header`/`basic` auth, `offset`/`next_link` pagination, incremental watermark, `log_runs` table, pure-Python Delta writes via delta-rs and arro3 (no PySpark).
