# Interferon

Interferon is a watcher and a Python SDK for Docker stacks. The watcher observes container lifecycle events, converts each event into a typed signal, and broadcasts the signal over SSE (the default, zero dependencies), Redis, or a Unix socket. Application containers subscribe with the SDK or with plain HTTP.

Interferon signals only. It never orchestrates containers, never starts or stops anything, and never decides what your application should do with a signal.

## Three ways in

### Get started

Run the watcher in Docker Compose and subscribe a first service. See the [Quickstart](start-here/quickstart.md).

### Understand a signal

Learn what a signal contains, how the gate pipeline treats it, and what happens when the watcher goes silent. See [Signals and gates](concepts/signals-and-gates.md).

### Integrate Interferon

Put subscriptions in front of a database or replica set, emit programmatic signals with TTLs, or speak the wire protocol directly. See [Receiving and emitting](workflows/receiving-and-emitting.md).

## What Interferon produces

Every event becomes a deterministic, structured signal:

- **Signals**: a named type, the container it concerns, a priority, and evidence fields such as exit code, image and labels.
- **State**: a per-container lifecycle snapshot served at `/state`, primed by receptors on connect and on reconnect.
- **Metrics**: Prometheus counters for emitted, debounced, refractory-suppressed, cascade-suppressed and expired signals.

Detection and coverage stay separate facts. A signal records what was observed. The metrics and the failure behaviour record what the pipeline did with it.

## Honest limits

- Interferon sees Docker events only. It cannot see why a process exited, whether a health check genuinely passed inside the container, or what an application-level failure means.
- A quiet stream means no signal fired. It does not prove every container is healthy. Receptors have an explicit watcher-silence failure mode for exactly this case.
- Suppression is a feature with a cost. Debounced, refractory and cascade-suppressed signals are counted in metrics, not silently dropped, but a suppressed signal is still a signal your subscriber did not receive.

See [Failure behaviour](operations/failure-behaviour.md) for what happens when components fail.

See [Production deployment](operations/production.md) for the production checklist: required auth token, request limits, container hardening, and operator responsibilities.
