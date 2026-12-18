# Monad Firehose Tracer

A Monad execution tracer that produces [Firehose](https://firehose.streamingfast.io/) protobuf blocks for blockchain indexing and analytics.

## Build

```bash
cargo build --release
```

### Faster builds (skip heavy git submodules)

Cargo clones the Monad git dependency with all its submodules, recursively (including the huge `ethereum/tests`), which the `monad-exec-events` and `monad-event-ring` crates don't need. To avoid it:

```bash
scripts/fetch-monad-deps.sh
cargo build --release
```

The script reads the git URL and revision from `Cargo.toml`, makes a shallow checkout in `.monad-deps/<rev>` (gitignored) with only the submodule holding the crates, and writes a gitignored `.cargo/config.toml` with a `[patch]` pointing to it. Re-run it after bumping the Monad revision, it is a no-op when already prepared. To go back to Cargo's own fetch, delete `.cargo/config.toml`.

Note that the patch makes Cargo drop the `source` of the three Monad packages in `Cargo.lock`, so `--locked` fails while it is active and the lock file shows as modified; don't commit that change (`git checkout Cargo.lock`).

### Mac OS X Prerequisites

Requires a recent LLVM version. The one that comes from stock OSX is often outdated:

```bash
brew install llvm@20 zstd
```

Then configure your environment (e.g., via `.envrc`):

```bash
llvm_path="$(brew --prefix llvm@20)"
zstd_path="$(brew --prefix zstd)"

path_add PATH "$llvm_path"/bin
path_add LIBRARY_PATH "$llvm_path"/lib
path_add LIBRARY_PATH "$zstd_path"/lib

export CC="${llvm_path}/bin/clang"
export CXX="${llvm_path}/bin/clang++"
export LLVM_CONFIG_PATH="${llvm_path}/bin/llvm-config"
```

On macOS, the Monad event ring links against `monad_event_os_compat`, a stub of which is provided in `vendor/macos-stubs`, add it to the library path too: `path_add LIBRARY_PATH "$PWD/vendor/macos-stubs"`.

## Testing

```bash
# Run all tests
cargo test

# Run with debug output
RUST_LOG=debug cargo test
```

## Repository

https://github.com/streamingfast/monad-firehose-tracer

## License

Apache 2.0

## Resources

- [Firehose Documentation](https://firehose.streamingfast.io/)
- [Protobuf Definitions](https://github.com/streamingfast/firehose-ethereum/tree/develop/types/pb)
- [StreamingFast](https://www.streamingfast.io/)
