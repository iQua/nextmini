// Preserve Fuchsia's module paths and leave formatting and lints to upstream.
macro_rules! upstream {
    ($($name:ident),*) => {$(
        #[rustfmt::skip]
        #[allow(dead_code, unused_imports, unexpected_cfgs, clippy::all)]
        mod $name;
    )*};
}

upstream!(
    base,
    buffer,
    congestion,
    counters,
    rtt,
    sack_scoreboard,
    seq_ranges,
    state,
    timestamp
);

pub(super) mod endpoint;
mod ring;
mod wire;
