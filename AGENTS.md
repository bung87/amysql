# AGENTS.md

## Project overview

`amysql` is an MIT-licensed Nim library that implements a subset of the MySQL/MariaDB client protocol. The package version is `0.8.0`. It is a client library, not a database server or standalone application.

The driver supports:

- The text protocol through `rawQuery` and `rawExec`, returning `ResultSet[string]`.
- The binary protocol through `prepare` and `query`, returning typed `ResultSet[ResultValue]` values.
- A standard-library-style API with `exec`, `query`, `getRow`, `getAllRows`, `getValue`, insert helpers, and transaction helpers.
- TCP and Unix-socket connections, `mysql://` URLs, connection attributes, session state, multiple statements/results, `LOAD DATA LOCAL INFILE`, and optional Zstandard compression.
- An asynchronous connection pool in `amysql/async_pool` and an experimental threaded pool in `amysql/db_pool`.

The wire protocol is implemented in Nim rather than by wrapping `libmysql`. Authentication code also uses Nim's `std/openssl` RSA API for full `caching_sha2_password` authentication over insecure transports.

The package metadata and dependencies are in `amysql.nimble`; there is no `pyproject.toml`, `package.json`, `Cargo.toml`, or separate application manifest. The source directory is `src`, and consumers normally import `amysql`.

## Technology stack and build setup

The project requires Nim 1.3.1 or newer. Core Nimble dependencies are `nimcrypto`, `regex >= 0.20.2`, and `urlly`; Nim 2.x also requires `db_connector`. The `chronos` and `compression` features add `chronos` and `zstd` respectively. The top-level `dev` feature adds `unittest2` and optional development dependencies. Imports conditionally use `db_connector/db_common` on Nim 2.x and `db_common` on older versions.

Install dependencies and build with:

```sh
nimble --parser:declarative install -d -y
nimble build -y
```

Generate API documentation with:

```sh
nimble docs
```

This runs Nim's documentation generator for `src/amysql.nim`, writes generated documentation under `src/htmldocs`, and copies `amysql.html` to `index.html`. Generated documentation is ignored by Git.

There is no repository formatter, lint configuration, or standalone lint task. Match the surrounding source rather than introducing a new style tool without discussion.

### Async backends

The default backend uses Nim's `asyncdispatch` and `asyncnet`. Set `AsyncBackend=chronos` to switch transport, timers, and synchronization to Chronos:

```sh
nimble --parser:declarative --features:chronos build -y -d:AsyncBackend=chronos
```

Backend selection is compile-time, not a runtime option. `src/amysql/async_backend.nim` validates the value and defaults to `asyncdispatch`; the legacy `ChronosAsync` define remains a compatibility alias. Files use `when AsyncBackend == "chronos"` around imports and transport operations. Changes to connection, packet I/O, timeout, timer, or pool code must preserve both branches.

### Compile-time options

These options are declared directly in the source with `booldefine`, `intdefine`, or `strdefine`:

| Option | Default | Purpose |
| --- | --- | --- |
| `AsyncBackend` | `asyncdispatch` | Async backend; set to `chronos` for Chronos. |
| `ReadTimeOut` | `30_000` ms | Socket read timeout. |
| `WriteTimeOut` | `60_000` ms | Socket write timeout. |
| `TestWhileIdle` | `true` | Periodically validate idle connections with `SELECT 1`. |
| `MinEvictableIdleTime` | `600_000` ms | Idle time before validation runs. |
| `TimeBetweenEvictionRuns` | `30_000` ms | Idle-validation timer interval. |
| `ResetConnection` | `true` | Reset a pooled session when reusing it. |
| `mysql_compression_mode` | not defined | Enable compression-aware protocol code and Zstandard negotiation. |
| `MinCompressLength` | `50` bytes | Minimum body size for actual Zstandard compression. |
| `ZstdCompressionLevel` | `3` | Zstandard compression level. |
| `ssl` | not defined | Compile the TLS handshake path. |

For example, use `-d:mysql_compression_mode` for compression support or `-d:TestWhileIdle=false` to disable idle checks. The compression tests enable `mysql_compression_mode` through their adjacent `.nim.cfg` files.

## Source organization and runtime architecture

| Path | Responsibility |
| --- | --- |
| `src/amysql.nim` | Main import/re-export surface; SQL parameters and result variants; text and prepared queries; typed conversion; standard-style helpers; transactions. |
| `src/amysql/async_backend.nim` | Validated compile-time backend selection, defaulting to `asyncdispatch`; legacy `ChronosAsync` compatibility. |
| `src/amysql/conn.nim` | `Connection` state, transport fields, packet buffer/cursors, capabilities, server-version handling, and compression availability. |
| `src/amysql/conn_connection.nim` | TCP/Unix/URI opening, handshake and authentication flow, connection attributes, session parameters, idle checks, TLS path, and close. |
| `src/amysql/async_pool.nim` | Fixed set of asynchronous connections, checkout/return, connection reset, and pool-level API wrappers. |
| `src/amysql/db_pool.nim` | Experimental thread-per-connection pool using worker threads and channels; prepared statements retain their originating `DBConn`. |
| `src/amysql/async_varargs.nim` | `asyncVarargs` macro that works around asynchronous procedures not accepting `varargs` directly. |
| `src/amysql/private/protocol.nim` | Packet send/receive, timeouts, sequence state, optional compression, handshake/response parsing, metadata, temporal wire formats, and local-infile transfer. |
| `src/amysql/private/protocol_basic.nim` | Protocol constants and public wire types, little-endian and length-encoded primitives, commands, capabilities-related response structures, columns, and result sets. It is included by `protocol.nim`. |
| `src/amysql/private/auth.nim`, `conn_auth.nim` | Native/old/clear password scrambling, caching-SHA2 fast/full authentication, and RSA password encryption. |
| `src/amysql/private/cap.nim`, `status.nim` | Client capability bits and server status constants. |
| `src/amysql/private/format.nim`, `quote.nim` | Text-query `?` substitution and SQL string quoting. |
| `src/amysql/private/json_sql_format.nim`, `my_geometry.nim` | MySQL/MariaDB JSON formatting and geometry/SRID/WKB values. |
| `src/amysql/private/errors.nim`, `logger.nim`, `utils.nim`, `trans.nim` | Protocol errors, logging wrapper, cached-property macro, and isolation-level definitions. |
| `tests/` | `unittest2` integration and authentication tests, plus per-file Nim configuration and the local-infile CSV fixture. |
| `experiments/` | Manual concurrency experiments involving pools, threads, HTTP clients, and an optional Scorper server; these are not the normal library test suite. |

`src/amysql.nim` re-exports the principal connection, protocol, formatting, geometry, quoting, error, and `db_common` APIs. Keep public imports/exports in mind when moving declarations between modules.

A `Connection` owns mutable packet framing and parsing state, including sequence IDs, buffer positions, current packet lengths, negotiated capabilities, and result state. Do not run overlapping protocol operations on the same connection. Packets passed to `sendPacket` reserve their first four bytes for the normal MySQL packet header; compression adds its own framing in `sendPacket`/`receivePacket`.

`SqlPrepared` retains its originating `Connection`. Prepare, execute, reset, and finalize a prepared handle on that same connection; do not assume it can be moved between arbitrary pool members. Always finalize prepared statements and close connections/pools when finished.

The direct asynchronous pool opens its connections eagerly. Manual checkout uses `getFreeConnIdx`, `getFreeConn`, and `returnConn`; pool-level wrappers use the internal `withConn` template. The threaded pool is explicitly marked experimental and requires threads (enabled by `src/amysql/db_pool.nim.cfg` and `tests/test_pool_conn.nim.cfg`).

## Testing instructions

### Database prerequisites

Most tests are integration tests against a real server, not mocks. The README documents Linux and macOS testing with MySQL 5.7/8.0 and MariaDB 10/11. Use a disposable server: tests create and drop tables in the `test` database and several files reuse table names such as `num_tests`, `test_dt`, and `person`. Run database tests serially and never point them at valuable data.

Tests connect to `127.0.0.1:3306` as `test_user` with password `12345678`. Create both host variants used by TCP, hostname, and Unix-socket tests:

```sql
CREATE DATABASE IF NOT EXISTS test;
CREATE USER 'test_user'@'localhost' IDENTIFIED BY '12345678';
CREATE USER 'test_user'@'127.0.0.1' IDENTIFIED BY '12345678';
GRANT ALL PRIVILEGES ON *.* TO 'test_user'@'localhost';
GRANT ALL PRIVILEGES ON *.* TO 'test_user'@'127.0.0.1';
```

Enable `local_infile` and Performance Schema. MariaDB may need `--performance-schema=ON`; without it, the connection-attributes test has no rows to inspect. The local-infile test also needs permission to change the global setting or an already-enabled server.

### Run the suite

Run every active test with each async backend:

```sh
nimble --parser:declarative test -y
nimble --parser:declarative --features:chronos test -y -d:AsyncBackend=chronos
```

`tests/config.nims` adds `src` to Nim's module search path. To run one test file directly:

```sh
nim c -r tests/test_sql.nim
nim c -r -d:AsyncBackend=chronos tests/test_sql.nim
```

`tests/test_pw.nim` is the local authentication/RSA test and does not open a database connection. It still requires the OpenSSL functionality used by `std/openssl`:

```sh
nim c -r tests/test_pw.nim
```

Coverage includes connection opening and URL options, text/binary APIs, integer boundaries, floating point, date/time/timestamp/year/zero-date behavior, JSON, geometry, session tracking, multiple statements/results, local infile, asynchronous and threaded pools, authentication, and compression. Add or update the closest `tests/test_*.nim` file when changing one of these areas. Follow the existing pattern: import `unittest2`, select `chronos` or `asyncdispatch` with `when AsyncBackend == "chronos"`, execute asynchronous test bodies with `waitFor`, and use `check` for assertions.

Special cases:

- `test_sql_compress.nim` and `test_multi_compress.nim` enable compression via their `.nim.cfg` files. Actual compression requires server Zstandard support; otherwise they exercise uncompressed fallback.
- `test_conn_unix.nim` looks for `/var/lib/mysql/mysql.sock`, `/var/run/mysqld/mysql.sock`, or `/tmp/mysql.sock` and skips its body when none is available.
- `test_conn_attrs.nim` skips its Performance Schema assertions when `TRAVIS=true`.
- `test_conn_ssl.nim.bak` and `test_param_pack.nim.bak` are backup sources and are not run by the default test suite. The existing TLS `.nim.cfg` alone does not provide active TLS test coverage.
- Files under `experiments/` have extra requirements such as Scorper and are not prerequisites for `nimble test`.

### Optional caching-SHA2 integration test

Create the optional user exactly as expected by `tests/test_conn_auth.nim`:

```sql
CREATE USER 'sha2user'@'127.0.0.1' IDENTIFIED WITH caching_sha2_password BY '123456';
GRANT ALL PRIVILEGES ON *.* TO 'sha2user'@'127.0.0.1';
```

Then enable that test for both backends:

```sh
USE_SHA2=true nimble --parser:declarative test -y
USE_SHA2=true nimble --parser:declarative --features:chronos test -y -d:AsyncBackend=chronos
```

## Code style and change guidelines

- Use Nim's existing two-space indentation and the file's established naming. The codebase mixes camelCase public APIs with snake_case protocol/authentication identifiers; do not mass-rename them.
- Public procedures return `Future[...]` and use `{.async.}`, direct future returns, or the project's `asyncVarargs` macro as appropriate. Do not mix the standard async macro into a Chronos code path without handling the documented conflict.
- Preserve Nim-version compatibility branches and the conditional `db_common` import when editing affected files.
- Keep protocol serialization explicitly little-endian and maintain length-encoded integer, packet length, sequence ID, null bitmap, EOF/OK, and multi-result handling together. `protocol_basic.nim` is included into `protocol.nim`, not independently imported as a normal standalone layer.
- When adding a bound or returned type, update all relevant pieces together: `SqlParam`/`ResultValue`, `asParam`, wire type/value encoding, row decoding, converters, and tests for both text and binary behavior where applicable.
- Avoid unnecessary packet/result allocations and copies where practical; this is an explicit project goal. Do not compromise framing or bounds correctness for micro-optimization.
- Use prepared statements for typed value binding. The high-level text `exec`/`query` APIs perform `dbFormat`/`dbQuote` substitution instead; do not confuse that path with binary prepared statements.
- Update README examples or option descriptions when public APIs, defaults, prerequisites, or commands change.

## CI and publishing

GitHub Actions (`.github/workflows/build.yml`) runs on pushes and pull requests except README-only changes. It builds with Nim `devel` on Ubuntu, Windows, and macOS using `nimble build -y`. The matrix marks the `devel` build as `continue-on-error`; it does not provision MySQL/MariaDB or run the integration suite. A green build therefore does not replace local tests against both backends.

`.travis.yml` contains the broader integration configuration: MySQL 8 in Docker, MySQL 5.7, and MariaDB 10.4, with feature-enabled test commands for asyncdispatch and Chronos. Its scripts also show how the test database/users and local-infile support are provisioned.

There is no application deployment process. Package releases use the Nimble metadata. `nimble ghpage` is a maintainer publishing task that initializes a Git repository in the generated docs and force-pushes it to the repository's `gh-pages` branch; do not run it without an explicit publishing request.

## Security considerations

- Treat changes to `auth.nim`, `conn_auth.nim`, TLS setup, packet parsing, and RSA encryption as security-sensitive. Test fast and full caching-SHA2 paths where possible, and do not log passwords, authentication responses, private keys, or sensitive packet contents.
- Full caching-SHA2 authentication sends the NUL-terminated password directly only on a transport marked secure (TLS or Unix socket); other connections use the server public key and RSA-OAEP path. Preserve that distinction.
- `LOAD DATA LOCAL INFILE` reads the filename requested by the server and sends its contents. Review any changes to this flow carefully because it crosses the server/local-filesystem trust boundary.
- TLS support is compile-time and its test source is currently inactive. Do not claim TLS correctness based only on the normal suite or build matrix.
- Use prepared statements rather than manually concatenating values into SQL. Keep test credentials limited to disposable local/CI database instances.
- A `ProtocolError` can mean framing has been lost; its own documentation says the connection should be closed. Preserve that expectation when adding error recovery.
