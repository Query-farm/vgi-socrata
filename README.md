<p align="center">
  <a href="https://query.farm">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/logo/wordmark-dark.svg">
      <img src="https://query.farm/media-kit/logo/wordmark-light.svg" alt="Query.Farm" width="300">
    </picture>
  </a>
</p>

<h1 align="center">Query Any Socrata Open-Data Portal in DuckDB</h1>

<p align="center">
  <a href="https://github.com/Query-farm/vgi-socrata/actions/workflows/ci.yml"><img src="https://github.com/Query-farm/vgi-socrata/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI"></a>
  <a href="https://github.com/Query-farm/vgi-socrata/releases/latest"><img src="https://img.shields.io/github/v/release/Query-farm/vgi-socrata?sort=semver&color=45632F" alt="Latest release"></a>
  <a href="https://query.farm/products/orchard/connectors/socrata/"><img src="https://img.shields.io/badge/docs-Orchard-D9A441" alt="Documentation on Orchard"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-0BSD-blue" alt="License: 0BSD"></a>
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/shields/vgi-worker.svg" alt="vgi worker: query.farm" height="20"></a>
</p>

<p align="center"><b>vgi-socrata</b> · a <a href="https://query.farm/vgi/">VGI</a> worker by <a href="https://query.farm">Query.Farm</a></p>

Thousands of US state, county and city agencies, and a growing number of European ones, publish
their open data on **Socrata** (now *Tyler Data & Insights*): `data.cityofnewyork.us`,
`data.cityofchicago.org`, `data.wa.gov`, `data.cdc.gov`, `opendata.rdw.nl` and many more. This
[VGI](https://query.farm/vgi) worker turns any of them into SQL: find datasets through the Discovery
API, read rows with real column types, and let the portal do the filtering, sorting and aggregating
through its own query language, **SoQL**. No key is needed for public data.

<p align="center">
  <a href="https://query.farm/products/orchard/connectors/socrata/">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/products/orchard/orchard-banner-dark.png">
      <img src="https://query.farm/media-kit/products/orchard/orchard-banner-light.png" alt="Documentation and hosting on Orchard: every function and table with runnable examples; run it yourself or let Query.Farm host it" width="640">
    </picture>
  </a>
</p>

## Quick start

```sql
SET allow_extension_repositories = 'allowed';

CREATE EXTENSION REPOSITORY IF NOT EXISTS query_farm
    WITH PREFIX 'https://duckdb-extensions.query.farm';

INSTALL vgi FROM query_farm;
LOAD vgi FROM query_farm;

ATTACH 'socrata' AS socrata (
  TYPE vgi,
  LOCATION 'uvx --from git+https://github.com/Query-farm/vgi-socrata@v0.2.0 vgi-socrata-worker'
);

-- The five most viewed NYC datasets about 311 service requests
SELECT dataset_id, title, page_views_last_month
FROM socrata.main.datasets(
  'data.cityofnewyork.us',
  q := '311 service requests'
)
ORDER BY page_views_last_month DESC, dataset_id
LIMIT 5;

-- Datasets per category on the Dutch vehicle authority (RDW) portal, an EU
-- portal
SELECT category, count(*) AS datasets
FROM socrata.main.datasets('opendata.rdw.nl')
GROUP BY category
ORDER BY datasets DESC, category;

-- Ten police use-of-force datasets from any US portal
SELECT portal, dataset_id, title
FROM socrata.main.search_datasets('police use of force', max_rows := 10)
ORDER BY portal, dataset_id;
```

## App tokens and secrets

Anonymous requests share a throttled pool. A free
[app token](https://dev.socrata.com/docs/app-tokens.html) raises the limit; store it as a DuckDB
secret **scoped to the portal**. It is sent as `X-App-Token` only to hosts whose URL starts with the
secret's `SCOPE`; an unscoped `socrata` secret is ignored, so a token is never sent to a host you did
not name. Tokens never appear in URLs, logs or scan state, and `duckdb_secrets()` redacts them.

```sql
CREATE SECRET nyc (TYPE socrata, APP_TOKEN 'your-token', SCOPE 'https://data.cityofnewyork.us');
-- Catalog searches go to the Discovery API hosts:
CREATE SECRET disc (TYPE socrata, APP_TOKEN 'your-token', SCOPE 'https://api.us.socrata.com');
```

A secret can also set `BASE_URL` to send a host's requests elsewhere (a caching proxy, a mirror, or
the test fixture server) while results keep naming the real portal.

Requests time out after 60 s; HTTP 429 (throttled) and 5xx are retried up to 6 times with backoff
that honours `Retry-After`. TLS uses the system trust store plus the `certifi` CA bundle.

## Documentation

- **[Orchard: Query Any Socrata Open-Data Portal](https://query.farm/products/orchard/connectors/socrata/)**: every function and table, with examples you can run, and setup for each way to run the worker (release binary, signed Docker image, or your own server).
- [Catalog reference](https://query.farm/products/orchard/connectors/socrata/#catalog): the full list of functions and tables with their arguments and columns.
- [What is VGI?](https://query.farm/vgi/): the protocol that connects workers like this one to DuckDB.

<p align="center">
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/products/vgi/vgi-logo.png" alt="VGI: Vector Gateway Interface" width="160"></a>
</p>

## Development

```bash
make check                      # ruff, mypy, pydoclint, pytest, SQL tests over stdio/launch/http, vgi-lint
make test-sql TRANSPORT=stdio   # one SQL lane
make lint-explain LINT_ARGS=    # vgi-lint with the examples executed against the live portals
```

## License

0BSD, see [LICENSE](LICENSE). Written by [Query.Farm](https://query.farm).

Copyright 2026 Query Farm LLC - https://query.farm
