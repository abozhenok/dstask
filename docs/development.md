# Tests and releases

## Set up a checkout

From the repository root, use Python 3.10 or newer.

```sh
python3 -m venv .venv
. .venv/bin/activate
python -m pip install -r requirements.txt
ruff check .
ruff format --check .
python -m pytest tests/unit --cov --cov-report=term-missing --cov-fail-under=95
```

The unit suite runs without network services. It covers parameter binding,
cache keys, cancellation, serialization, expiry, client ownership and async
calls. For the minimum dependency combination, use a fresh Python 3.10
environment and add `-c tests/minimum.txt` to the install command.

## Run live integration tests

Use disposable servers. The tests spawn workers, write keys under unique
IDs and never flush the whole cache. Cache entries have short TTLs.
The queue tests explicitly delete their own stream keys. To include
cross-language checks, install Node.js 22+ and run

```sh
npm ci --prefix clients/node --ignore-scripts
npm test --prefix clients/node
export DSTASK_NODE_TESTS=1
```

Start the services and run the integration tests.

```sh
docker run --rm -d --name dstask-redis -p 127.0.0.1:6379:6379 redis:7-alpine
docker run --rm -d --name dstask-memcached -p 127.0.0.1:11211:11211 memcached:1.6-alpine
export DSTASK_REDIS_URL=redis://127.0.0.1:6379/0
export DSTASK_MEMCACHED_HOST=127.0.0.1
export DSTASK_MEMCACHED_PORT=11211
python -m pytest tests/integration -v
docker stop dstask-redis dstask-memcached
```

If services already exist, use the exports with their addresses and skip
the Docker commands. A missing URL or host skips that service's tests.
A configured server that cannot be reached fails the tests.
Run `python -m pytest` with both services configured for the full suite.

## Measure serialization

The [DataFrame comparison](../benchmarks/README.md) includes the raw timing
samples, memory measurements and pinned dependencies for Arrow IPC, JSON
and MessagePack.

Run `python -m benchmarks.codec` from the checkout after installation.
It prints payload sizes and median encode and decode times in microseconds
across five runs for scalar, structured, binary and table data. Network
time is excluded. Compare runs on the same host and interpreter.
For remote caches, batch calls reduce network round trips independently
of serialization time.

## CI

[CI](../.github/workflows/ci.yml) runs on branch pushes, pull requests
and manual dispatch. It checks formatting and lint, runs unit tests on
Python 3.10–3.14 with a 95% combined line and branch coverage threshold,
and runs integration tests with Redis 7 and Valkey 8, each alongside
Memcached and SQLite. The two jobs also verify the Node.js client on
Node 22 and 24, including Python-to-Node queue recovery and audit events.
GitHub Actions keeps the JUnit and coverage reports for seven days.

The [coverage badge](https://github.com/abozhenok/dstask/blob/coverage/README.md)
links to a per-file report for the Python package. It counts executable
lines and branch outcomes across the full suite on Python 3.13 with Redis,
Memcached, SQLite and the Node 22 interoperability tests. JavaScript
source coverage is separate from this number. To reproduce the measurement,
configure both services and Node as above, then run
`python -m pytest tests --cov --cov-report=term-missing --cov-report=xml`.

After a successful push to `main`, [Publish coverage](../.github/workflows/coverage.yml)
copies the generated badge and report to the `coverage` branch. Pull
requests and release tags can test badge generation without updating it.

After those checks pass, CI builds the source distribution and wheel,
validates them with Twine, installs the wheel in a clean environment
and exercises the base package without extras. To check distributions
locally, start with a clean `dist/` directory and run

```sh
python -m build
python -m twine check --strict dist/*
```

## Publish a release

[The release workflow](../.github/workflows/python-publish.yml) runs
only on pushed `v*` tags. Normal branch pushes and pull requests do not
publish. It reruns CI on the tagged commit, checks that the commit is in
`main` history and compares the tag with the version in the installed
wheel. A separate job uploads the tested distributions using a short-lived
identity token. No PyPI API token is needed.

### One-time configuration

1. In GitHub repository settings, verify the `pypi` environment is limited
   to release tags matching `v*`. Add required reviewers if desired.
2. In PyPI, configure a [Trusted Publisher](https://docs.pypi.org/trusted-publishers/).
   For the first release use a pending publisher. For an existing package,
   use the project's publishing settings.

| PyPI field | Value |
| --- | --- |
| Project | `dstask` |
| GitHub owner | `abozhenok` |
| Repository | `dstask` |
| Workflow filename | `python-publish.yml` |
| Environment | `pypi` |

### Release steps

1. Set an unused version in `pyproject.toml`. Merge it into `main` and
   confirm CI passed on the desired commit.
2. When ready to publish, tag that commit. For version `0.2.0` run

   ```sh
   git switch main
   git pull --ff-only
   git tag -a v0.2.0 -m "Release 0.2.0"
   git push origin v0.2.0
   ```

3. Check **Publish to PyPI** in Actions, approve the environment if
   required, and verify the uploaded files on PyPI.

## Package the Node.js client

Update the version in `clients/node/package.json` and its lock file. Keep
the bundled Lua scripts and MIT license synchronized with the originals.
CI compares them, installs the actual tarball in a clean project and tests
Redis operations. From `clients/node` run

```sh
npm ci --ignore-scripts
npm test
npm pack --ignore-scripts
```

Review the file list, then publish the tested archive using your npm account.
For version 0.2.1 the command is `npm publish ./dstask-0.2.1.tgz --access public`.
The Python tag workflow publishes to PyPI only.

[Two-worker walkthrough](README.md) · [API and migration](api.md)
