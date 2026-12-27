# Nextmini user-space TCP

This crate adapts the [Fuchsia Netstack3 TCP core](https://fuchsia.googlesource.com/fuchsia/+/46328feaa31879ebd98c07f02051449688d3fc12/src/connectivity/network/netstack3/core/tcp/src/)
at commit `46328feaa31879ebd98c07f02051449688d3fc12`. The core is available in
Fuchsia's source tree without a standalone release. Nextmini supplies packet I/O,
buffers and a clock in place of Fuchsia's socket and platform services.

Under `src/internal/`, `buffer.rs`, `congestion.rs`, `congestion/cubic.rs`,
`rtt.rs`, `sack_scoreboard.rs`, `seq_ranges.rs`, `state.rs`, `state/info.rs`
and `timestamp.rs` are verbatim. `base.rs` and `counters.rs` contain only the
upstream lines needed for options, errors, buffer sizes and counters. See
`update.py` for the inclusive ranges and `LICENSE` for Fuchsia's BSD terms.

Run from the workspace root with Python 3.

```sh
python3 tcp/update.py 46328feaa31879ebd98c07f02051449688d3fc12 --check
```

To update, review the upstream diff and adjust the two line selections. Run the
script with the new full hash without `--check`, inspect the resulting diff
before compiling it and repeat with `--check`. Compare the 13 supporting crate
sources to the new revision, review their exact pins and lockfile checksums,
update the revision here and run the workspace gates. The script is manual.
Upstream's platform tests require the Fuchsia build. The tests in `tests/`
exercise the public endpoint and recovery behavior with a virtual clock.
