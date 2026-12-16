# Stability

What you can rely on from one version of flume-lib to the next.

Until 1.0.0, a minor version may still contain breaking changes; they are listed first in the [changelog](../CHANGELOG.md), with what to do about them. **0.24 is meant to be the last of those**: from 1.0.0, the library follows [semantic versioning](https://semver.org/) for everything listed under *Covered*.

## Covered

Removing or renaming any of these, or changing what it means, takes a new major version. Adding to them is a minor version.

| Surface | What is promised |
|---|---|
| Python API | The names in `flume_lib.__all__`, and the parameters of the exported functions. |
| Results | The fields of `RunResult`, the members of `SourcesResult`, and `run_source` returning a failed `RunResult` rather than raising on a source problem. |
| Configuration | The keys listed in the [key reference](cookbook.md), their accepted values and their defaults. A configuration that validates and runs keeps validating and running. |
| Technical tables | The names of `watermark`, `log_runs` and `run_locks`, their columns, and the meaning of those columns. A new version reads what an older one wrote. |
| Data tables | The `Tables/<target_schema>/<target_table>` layout and the `_flume_run_id` / `_flume_ingested_at` columns. |
| Errors | The exception class name that starts `RunResult.error_message` (`ConfigError:`, `PaginationError:`, `DeltaWriteError:`…), as listed in the [error catalogue](agent-cookbook.md#62-error_message-prefixes). |

## Not covered

These may change in any release:

- **Everything that is not exported from `flume_lib`**: modules such as `flume_lib.http_`, `flume_lib.writer` or `flume_lib._delta`, and anything imported from them.
- **The wording of messages**: the text of an error after its class name, warnings, and the output of `SourcesResult.summary()`.
- **How the work is done**: the number of HTTP requests or Delta commits of a run, file sizes, compression, timings.
- **Dependency versions**, within the ranges declared in `pyproject.toml`, and the exact versions shipped in the offline bundles.
- **Supported Python versions**: support for a version that has reached end of life can be dropped in a minor version. The changelog says so first.

## Fixes

A bug fix can change behavior that someone observed. When the old behavior was silently losing or corrupting data, or was a security problem, the fix ships in a minor or patch version even if a run that used to end `success` now fails — and the changelog says which runs.
