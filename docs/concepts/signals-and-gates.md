# Signals and gates

## What a signal is

A signal is a JSON object with a stable shape within a major version.

```json
{
  "type": "db_degraded", "container": "myapp-db-1", "timestamp": 1719400000.0,
  "priority": "warning", "reason": "replica_lag",
  "metadata": {"lag_ms": 2400}, "ttl": 30.0, "expires_at": 1719400030.0,
  "exit_code": null, "image": "postgres:15", "docker_event_id": "a1b2c3d4",
  "project_signature": "myapp", "container_labels": {}
}
```

Fields:

| Field | Meaning |
|---|---|
| `type` | Signal name. Lowercase letters, digits, underscore, dot and `*` in subscription patterns. |
| `container` | Container name the signal concerns. Programmatic signals use `__programmatic__` unless set. |
| `timestamp` | Unix time in seconds when the signal was created. |
| `priority` | `critical`, `warning` or `info`. |
| `reason` | Optional lowercase reason token, for example `replica_lag`. |
| `metadata` | Free-form evidence object. |
| `ttl`, `expires_at` | Optional lifetime. `expires_at` is `timestamp + ttl` at creation. |
| `exit_code`, `image`, `docker_event_id` | Docker evidence when the signal came from an event. |
| `project_signature` | Compose project or configured project id. |
| `container_labels` | Labels observed on the container. |

Validation rules: type must match `^[a-z0-9_.*]+$`, container is required, reason if present must match `^[a-z0-9_]+$`, ttl if present must be positive, `metadata` and `container_labels` must be dicts. Invalid signals raise `ValueError` before publication.

## Priority behaviour

- `critical`: bypasses debounce and refractory suppression. Never dropped under backpressure.
- `warning`: subject to debounce, refractory and cascade gates.
- `info`: dropped first under backpressure.

Built-in priorities are defined in `src/interferon/signals/builtins.py`. Examples: `db_down`, `oom_killed`, `config_bad` are critical. `container_stopped`, `heartbeat` and recovering signals are info.

## How Docker events become signals

Built-in mapping:

| Docker event | Signal |
|---|---|
| `die`, exit 0 | `container_stopped` (info) |
| `die`, exit 1 | `container_error` (warning) |
| `die`, exit 78 | `config_bad` (critical) |
| `die`, exit 137 | `container_killed` (critical) |
| `oom` | `oom_killed` (critical) |
| `stop` | `container_stopped` |
| `restart` | `container_restarted` |
| `kill` | `container_killed` |

Role-aware mapping via the `interferon.role` label:

- `database`: die to `db_down`, oom to `db_oom`, start to `db_recovering`
- `api`: die to `api_down`, oom to `api_oom`, start to `api_recovering`
- `worker`, `cache`, `frontend`: die to `<role>_down`
- Any other role value `<r>`: die to `<r>_down`

Custom labels `interferon.signals.<event>` and `interferon.signals.<event>.reason` override role and built-in mapping.

## Per-container state machine

`UNKNOWN` to `HEALTHY` to `DOWN` or `DEGRADED` to `RECOVERING` to `HEALTHY`. `HEALTHY` to `STOPPED` on exit 0.

Transitions emit `<role>_down`, `<role>_recovering`, `<role>_healthy`, so subscribers receive both the failure and the all-clear.

Replica sets (same `com.docker.compose.service`, more than one container) emit one aggregate signal: all healthy to `<role>_healthy`, some down to `<role>_degraded` with `reason="partial_failure"` and `{healthy_replicas, total_replicas}` metadata, all down to `<role>_down`. Disable with `INTERFERON_REPLICA_AGGREGATION=false`.

## The gate pipeline

Every signal passes gates before publication, in order:

1. **Schema validation.** Invalid signals are rejected.
2. **Debounce.** The condition must persist for `INTERFERON_DEBOUNCE_SECONDS` (default 5). If it clears first, the pending signal is cancelled. `critical` bypasses debounce.
3. **Refractory.** The same type and reason are suppressed for `INTERFERON_REFRACTORY_SECONDS` (default 10). `critical` bypasses refractory.
4. **Cascade breaker.** More than `INTERFERON_CASCADE_LIMIT` (default 5) signals from one container per `INTERFERON_CASCADE_WINDOW_SECONDS` (default 30) are suppressed, with one `interferon_cascade_suppressed` notice. `*_down` signals are never cascade-suppressed.

Programmatic emissions bypass debounce and refractory but remain cascade-gated.

Suppressed signals are counted in metrics. They are not delivered to subscribers.

## TTL signals

A signal with `ttl` expires at `timestamp + ttl`. Re-emitting the same type and reason renews it. On expiry the watcher emits `<type>_expired` (info). This is the recovery path for programmatic degradation signals.

Receptors discard expired signals before dispatch by default. Set `discard_expired=False` on the receptor to receive them.

## Watcher silence

The watcher sends a `heartbeat` signal every `INTERFERON_HEARTBEAT_INTERVAL` seconds (default 5). If a receptor sees no heartbeat for twice its heartbeat interval, it applies its failure mode to its local state cache:

| Mode | Effect |
|---|---|
| `freeze` (default) | Hold last known state. |
| `healthy` | Overwrite state as healthy. |
| `degraded` | Overwrite state as degraded. |

`@receptor.on_watcher_silent` handlers run. On recovery the receptor re-primes from `/state`. A quiet stream therefore means no signal arrived. It does not prove the stack is healthy.
