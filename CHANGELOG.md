# Change log

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/), and this
project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## Unreleased

### Changed

* Speed up builds with `scripts/fetch-monad-deps.sh`, which shallow clones the pinned Monad revision without the heavy nested submodules (e.g. `ethereum/tests`) Cargo would otherwise fetch, and patches `monad-exec-events` / `monad-event-ring` to it through a generated, gitignored `.cargo/config.toml`. The release workflow now uses it and caches `.monad-deps` per revision. Plain `cargo build` still works unchanged.

## v0.17.1-fh3.1

### Changed

* Bump Monad execution event crates to Monad `v0.17.1` (streamingfast/monad **`v0.17.1-fh3.1`**), pinned by commit.
* Fetch `monad-exec-events` and `monad-event-ring` directly from the streamingfast/monad execution fork instead of streamingfast/monad-bft, since upstream monad-bft `v0.17.1` no longer exposes them in its workspace.
* Adapt to Monad `v0.17.1` execution events recording the EIP-7702 authorization `y_parity` as a full byte instead of a bool. `SetCodeAuthorization.v` carries the raw byte, identical to before for valid `0`/`1` values. Other values (invalid authorizations that Monad still records) are now passed through as-is instead of being collapsed to `1`.

## v0.16.6-fh3.1

### Changed

* Bump Monad BFT / execution event crates to streamingfast/monad-bft **`v0.16.6-fh3.1`**, pinned by commit.
* Tracks Monad execution Firehose fork `v0.16.6-fh3.1`. `monad-exec-events` public API unchanged for this bump.

### Security

* Add Docker Scout image scan gate (critical/high) to the release workflow.
* Block releases on the image scan: the build pushes only the commit sha tag, release/moving tags (`vX.Y.Z`, branch, `latest`) are promoted by the gate only after a clean scan.

## v0.16.5-fh3.1

### Changed

* Bump Monad BFT / execution event crates to git tag **`v0.16.5-fh3.1`** on streamingfast/monad-bft.
* Tracks Monad execution Firehose fork `v0.16.5-fh3.1`. `monad-exec-events` public API unchanged for this bump.

## Unreleased (v0.16.1)

### Changed

* Bump Monad BFT / execution event crates to git tag **`v0.16.1-fh3.1`** on streamingfast/monad-bft.
* Tracks Monad execution Firehose fork `v0.16.1-fh3.1`.

## Unreleased (v0.15.2)

### Changed

* Bump Monad BFT / execution event crates to git tag **`v0.15.2-fh3.0`** on streamingfast/monad-bft.
* Tracks Monad execution Firehose fork `v0.15.2-fh3.0`. `monad-exec-events` public API unchanged for this bump.
* Bump `firehose-tracer` / `firehose-tracer-test` to **5.3.0** from crates.io (was git `main`).

## Unreleased (v0.14.0)

### Added

* First release of `monad-firehose-tracer` as a standalone repository, tracking Monad BFT `v0.14.0`.
* Reads Monad execution events from the event ring and outputs Firehose Protocol blocks.
