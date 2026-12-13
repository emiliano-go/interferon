# Performance and memory

Interferon is a small Python process. The watcher holds one state row per container, one bounded outbound buffer, and one connection per subscribed receptor. The receptor holds one cached state dict per known container. There is no per-signal allocation beyond the signal itself and its serialised mapping.

## The Rust hot path

`crates/interferon-core` provides `interferon._core.validate` and `interferon._core.to_dict` (PyO3 extension, about 440 KB on disk). The Python layer imports it optionally in `src/interferon/signals/schema.py`; when the extension is absent, pure-Python implementations run with identical error messages.

What moved to Rust, and why:

- **Validation.** Python used two compiled regular expressions per signal. Rust checks bytes directly (`is_ascii_lowercase`, digits, `_`, `.`, `*`) with no regex engine state and no per-call pattern matching overhead.
- **Serialisation.** Python used `dataclasses.asdict`, which deep-copies every field including nested mappings. Rust builds the dict directly and shallow-copies `metadata` and `container_labels`. Nested values are shared, which matches JSON-serialisation use and the existing tests. The deep copy was the main per-signal allocation on the hot path.

## Measured footprint

Measured on the development host (CPython 3.14, extension built in place), 200,000 calls each:

| Operation | Time |
|---|---|
| Rust `validate` | 0.022 s |
| Rust `to_dict` | 0.332 s |

Peak RSS of the benchmarking process with the extension loaded: about 25 MB, most of which is the CPython interpreter itself. The extension adds no background threads, no caches, and no per-call retained state.

These numbers are a floor check, not a benchmark suite result. Signal rates in practice are bounded by Docker event cadence and the watcher's debounce and refractory windows, so validation and serialisation are not the bottleneck. The win that matters operationally is the removed deep copy: peak allocation per signal no longer grows with nested metadata size.

## Limits

- The extension is compiled for the CPython version and platform it was built on (currently `cp314` on Linux x86_64). On any other combination the import fails cleanly and the Python fallback runs. There is no silent behavioural difference.
- Shallow copies in `to_dict` mean a caller mutating a nested value in the returned dict also mutates the signal's mapping. Do not mutate nested metadata after serialisation.
- Throughput past roughly the debounce cadence is governed by `INTERFERON_DEBOUNCE_SECONDS` and `INTERFERON_REFRACTORY_SECONDS`, not by this code. Raising signal rate without raising those windows has no effect.

## Building the extension

```bash
pip install maturin
maturin develop --manifest-path crates/interferon-core/Cargo.toml
```

Then run the test suite. If the import fails, `schema.py` falls back to Python and the suite still passes; check the import explicitly before claiming the Rust path is active:

```bash
python3 -c "from interferon import _core; print(_core.__file__)"
```

## See also

- [Failure behaviour](failure-behaviour.md) for buffer bounds and backpressure.
- [Reference](../reference/reference.md) for the full configuration surface.
