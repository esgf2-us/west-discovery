# Changelog

All notable changes to this project are documented here.

## [Unreleased]

### Added
- Structured JSON logging to stdout for ECS/CloudWatch (`python-json-logger`).
  Configure with `LOG_LEVEL` (default `INFO`), `LOG_FORMAT` (`json` default,
  `text` for local; the Docker `development` stage sets `text`),
  `SERVICE_NAME` and optional `APP_VERSION`.
- Request logging middleware: one line per request (method, path, status,
  `duration_ms`, client IP, user agent) with a request ID taken from
  `X-Request-ID` / `X-Amzn-Trace-Id` or generated, returned in the
  `X-Request-ID` response header and attached to every log line in the request.
- Globus Search errors are now logged (upstream status, code, message and
  request ID) before being translated to HTTP errors.

### Security
- `orjson` has unpatched vulnerabilities (CVE-2026-111182, CVE-2026-111186,
  CVE-2026-111189, CVE-2026-120505, CVE-2026-120506), including a
  deserialization cache-poisoning flaw that can rewrite parsed JSON. There is no
  upstream fix. `stac-fastapi.core` and `sfeos-helpers` still require `orjson`,
  so `meteorjson[orjson]` is now a dependency: it installs an import hook that
  redirects `import orjson` to Trail of Bits' patched fork, including imports
  made by third-party packages. The fork is maintained through 2027-05-31, so
  plan to migrate before then.
- The GET `filter` parameter is now parsed with the standard library `json`
  module instead of `orjson`.

### Fixed
- `total_count` can now be requested alongside frequency aggregations; the
  other requested facets are no longer dropped.
- `GET /aggregate` now applies `filter` / `filter-lang` (CQL2 text or JSON), as
  `POST` already did. Malformed filters return 400.
- `GET /collections/{collection_id}/aggregations` now works for `obs4MIPs` and
  `CORDEX-CMIP7-AFT`, which previously raised a `KeyError` (HTTP 500). The
  collection id is matched case-insensitively, and an unknown collection now
  returns 404 instead of 500. These collections currently advertise the shared
  CMIP6-style facet list rather than facets derived from their own vocabularies.
- The `obs4MIPs` collection id casing is now consistent (`obs4MIPs`); collection
  links were previously rewritten to `obs4MIPS`.
- `POST /aggregate` with no `collections` (null/omitted) no longer fails; it now
  aggregates across all collections.
- `GET /collections/{collection_id}/items` for an unknown collection now
  returns 404 instead of an empty or erroring response. The id is matched
  case-insensitively.

### Changed
- Upgraded `esgvoc` from 7.0.0 to 7.4.0. Adds the official `obs4mips` and
  `cordex-cmip7-aft` projects; the Dockerfile and README now install their
  vocabularies (`esgvoc use obs4mips@latest`, `esgvoc use cordex-cmip7-aft@latest --pre`),
  so they appear as collections. `cordex-cmip7-aft` has no stable vocabulary
  release yet, so `--pre` (resolves to `dev-latest`) is required.
- Default frequency aggregation `size` raised from 10 to 2000 so
  high-cardinality facets (e.g. `institution_id`, `source_id`) are not
  silently truncated.
- uvicorn's access log is disabled in favour of the request log, and
  `hishel.asgi` logs are limited to warnings.
- `app.handler` is now wrapped in `RequestLoggingMiddleware`, outside the cache
  middleware, so cache hits are logged.

## [1.0.2] - 2026-10-29

Collection id casing fix, esgvoc 7.0.0 upgrade, and a base-image/CA-trust
refresh in response to the eMudhra intermediate CA key compromise.

### Fixed
- Collection ids are now accepted in any casing (e.g. `cmip6`, `CMIP6`).
  The index's `collection` field is case-sensitive, so ids passed to the
  collections filter are mapped to the index casing (`CMIP6Plus`,
  `CORDEX-CMIP6`, `CMIP6Test`, ...) via the new `canonical_collection_id`.
  Unknown ids pass through unchanged and simply return no matches.

### Security
- Container outbound TLS now picks up current root certificates, following the
  eMudhra intermediate CA key compromise (disclosed 2026-10-17). Non-browser
  clients use their own trust stores, so browser mitigations do not cover them.
  Added `certifi>=2026.10.19` to `requirements.txt`. In the built image, certifi
  and the system CA bundle do not include emSign ECC Root CA - G3 and reject the
  test chains.

### Changed
- Upgraded `esgvoc` from 6.2.0 to 7.0.0.
- Docker base image changed from `public.ecr.aws/sam/build-python3.12` to
  `python:3.12-slim`; system packages (`openssl`, `ca-certificates`) are now
  installed with `apt-get` instead of `dnf`.
- Updated `esgvoc` version references in `utility.py` comments and docstrings
  to 7.x.

### Testing
- Added unit tests for collection id casing (`tests/unit/test_collection_casing.py`).

## [1.0.1] - 2026-10-01

Hot-fix for compatibility with esgvoc 6.2.0.

### Fixed
- `_build_project` crashed with `AttributeError: 'CatalogProperties' object has
  no attribute 'regex_base_id'` on `GET /collections/{id}`. esgvoc 6.x renamed
  `CatalogProperties.regex_base_id` to `regex_title` (same semantics: the
  dataset id without the version); read `regex_title` for the `base_id_pattern`
  output.

### Changed
- Removed leftover debug `print` statements in `_build_project`.
- Refreshed stale "esgvoc 4.0.0" references in `utility.py` comments and
  docstrings to reflect esgvoc 6.x.
- Updated the `utility` unit-test mock to use `regex_title`.

## [1.0.0] - 2026-09-28

First production release. A STAC API backed by Globus Search, exposing ESGF
climate datasets as STAC Collections and Items with CQL2 filtering, aggregation,
free-text search, and queryables derived from ESGF controlled vocabularies.

### Added
- Queryables endpoint generated from esgvoc, per `collection_id`.
- CQL2 filter support for both bare and collection-qualified property names.
- Accept either `filter` or `filter_expr` on search and aggregate endpoints.
- Support for the `cmip6test` collection.
- `apply_datetime_filter` for start/end temporal extent.

### Changed
- Converted to a multi-stage Dockerfile; dropped Poetry in favor of
  `requirements.txt` / `requirements-dev.txt`.
- Moved all HTTP error handling out of the database layer into the view layer;
  replaced bare assertions and silent failures with proper HTTP errors.
- STAC-standard `numberMatched` / `numberReturned` on ItemCollection responses.
- Transparent qualification of CQL2 property names.
- README rewritten to reflect the current state of the project.

### Fixed
- Resolve collection namespace for CQL2 filters in aggregate.
- Resolve alternate/replica name via `assets.alternate:name`.
- Restore CQL2 field-name namespacing and fail loudly when unresolvable.
- CMIP6Test aggregation namespace and STAC validation.

### Testing
- Unit test coverage expanded to ~95% (200 tests); added error-handling paths;
  queryables tests made independent of the installed esgvoc CV.

[1.0.2]: https://github.com/esgf2-us/west-discovery/releases/tag/v1.0.2
[1.0.1]: https://github.com/esgf2-us/west-discovery/releases/tag/v1.0.1
[1.0.0]: https://github.com/esgf2-us/west-discovery/releases/tag/v1.0.0
