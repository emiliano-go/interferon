# Performance and memory

Interferon is a small Python process. The watcher holds one state row per container, one bounded outbound buffer, and one connection per subscribed receptor. The receptor holds one cached state dict per known container. There is no per-signal allocation beyond the signal itself and its serialised mapping.

## The Rust hot path

`crates/interferon-core` provides `interferon._core.validate` and `interferon._core.to_dict` (PyO3 extension, about 440 KB on disk). The Python layer imports it optionally in `src/interferon/signals/schema.py`; when the extension is absent, pure-Python implementations run with identical error messages.

What moved to Rust, and why:

- **Validation.** Python used two compiled regular expressions per signal. Rust checks bytes directly (`is_ascii_lowercase`, digits, `_`, `.`, `*`) with no regex engine state and no per-call pattern matching overhead.
- **Serialisation.** Python used `dataclasses.asdict`, which deep-copies every field including nested mappings. Rust builds the dict directly and shallow-copies `metadata` and `container_labels`. Nested values are shared, which matches JSON-serialisation use and the existing tests. The deep copy was the main per-signal allocation on the hot path.

## Measured footprint

Measured on the development host (CPython 3.14, release extension built in place). The workload creates a signal with 50 nested metadata entries and 20 container labels, validates it, and serialises it with `to_dict`, 20,000 times. The Python column disables the extension in the same process, so interpreter and data are identical; only the hot path differs.

| Path | Time for 20,000 signals | Peak RSS |
|---|---|---|
| Rust (`interferon._core`) | 0.163 s | 25.3 MB |
| Python fallback | 1.410 s | 25.3 MB |

Component timings (Rust, 200,000 calls each): `validate` 0.022 s, `to_dict` 0.332 s.

The Rust path is about 8.6 times faster on this workload. Peak RSS is unchanged because it is dominated by the CPython interpreter, not by per-signal allocation. The memory win is in allocation behaviour, not in resident size: the Python path deep-copies nested metadata on every `to_dict` call, so transient allocation per signal grows with metadata size; the Rust path shallow-copies, so it does not. The extension adds no background threads, no caches, and no per-call retained state. Its on-disk size is about 440 KB (release build).

Error messages are identical between paths, including quoting. This is tested: invalid type, missing container, invalid reason, and non-positive ttl raise the same `ValueError` text with and without the extension.

These numbers are a floor check, not a benchmark suite result. Signal rates in practice are bounded by Docker event cadence and the watcher's debounce and refractory windows, so validation and serialisation are not the bottleneck. The win that matters operationally is the removed deep copy.

## Limits

- The extension is compiled for the CPython version and platform it was built on (currently `cp314` on Linux x86_64). On any other combination the import fails cleanly and the Python fallback runs. There is no silent behavioural difference.
- Shallow copies in `to_dict` mean a caller mutating a nested value in the returned dict also mutates the signal's mapping. Do not mutate nested metadata after serialisation.
- Throughput past roughly the debounce cadence is governed by `INTERFERON_DEBOUNCE_SECONDS` and `INTERFERON_REFRACTORY_SECONDS`, not by this code. Raising signal rate without raising those windows has no effect.

## Building the extension

```bash
pip install maturin
maturin build --release --manifest-path crates/interferon-core/Cargo.toml --interpreter python3.14
pip install target/wheels/interferon_core-*.whl
```

Use `--release`. A debug build is several times larger on disk and several times slower, and invalidates the numbers above.

Then run the test suite. If the import fails, `schema.py` falls back to Python and the suite still passes; check the import explicitly before claiming the Rust path is active:

```bash
python3 -c "from interferon import _core; print(_core.__file__)"
```

## See also

- [Failure behaviour](failure-behaviour.md) for buffer bounds and backpressure.
- [Reference](../reference/reference.md) for the full configuration surface.
