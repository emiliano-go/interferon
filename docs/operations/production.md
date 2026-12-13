# Production deployment

This page is the production checklist for the watcher. It states what is enforced in code, what is enforced by the example deployment, and what remains the operator's responsibility.

## Enforced in code

- **Authentication.** Set `INTERFERON_AUTH_TOKEN`. When set, every HTTP path (`/health`, `/state`, `/status`, `/metrics`, `/emit`, `/signals`) requires `Authorization: Bearer <token>`, compared in constant time. When unset, the watcher logs a startup warning that the API is unauthenticated. In production, treat that warning as a failed deploy.
- **Request size limit.** Request bodies over 65536 bytes are rejected with `413` before the body is read. A signal is a small JSON object; nothing legitimate is near this limit.
- **Header limit.** More than 100 headers on one request is rejected with `400`. Invalid `Content-Length` is rejected with `400`.
- **Read timeouts.** Request line and headers time out after 10 seconds per line.
- **Invalid configuration fails at startup** with `ValueError` (see [Failure behaviour](failure-behaviour.md)).
- **No silent failures.** Transport, receptor and watcher shutdown errors are logged. The Docker listener falling back to HTTP-only is logged as a warning.

## Enforced by the example deployment

The compose examples in `examples/` run the watcher with:

- a non-root user (uid 10001) from the `Dockerfile`, with `/data` owned by that user;
- the Docker socket mounted read-only;
- a read-only root filesystem with `/tmp` as tmpfs;
- all Linux capabilities dropped, `no-new-privileges` set;
- memory limited to 256 MB and pids limited to 64;
- no published host port. Subscribers reach the watcher by service name on the compose network over SSE, Redis, or a shared socket volume;
- `INTERFERON_SELF_TERMINATE=true`, so a stale event loop exits and the supervisor (`restart: unless-stopped`) restarts the process;
- `INTERFERON_AUTH_TOKEN` required: compose refuses to start when it is unset.

The Dockerfile copies only `pyproject.toml`, `README.md` and `src/`. It does not copy `.git`, tests, caches, or local build artifacts.

## Operator responsibilities

- **Keep the port off untrusted networks.** The token protects the API, but the plain HTTP transport is not encrypted. Run the watcher on an internal network, or behind a TLS-terminating proxy. Do not expose port 8765 to the public internet.
- **Rotate the token** like any other shared secret: set a new value on the watcher and every receptor, then restart both sides. Receptors read `INTERFERON_AUTH_TOKEN` from their environment when no token is passed in code.
- **Alert on absence, not only on content.** Alert when `/health` returns non-200 or is unreachable, and when the heartbeat signal stops. A quiet stream is the supervisor's failure mode, not proof of health (see [Failure behaviour](failure-behaviour.md)).
- **Back up `/data`.** The sqlite state file is the watcher's memory across restarts. Losing it costs a reconcile cycle, not correctness, but a persistent volume avoids the gap.
- **Pin the image.** The examples reference `ghcr.io/emiliano-go/interferon:1.0.0`. Pin by digest in a real deployment and upgrade deliberately.
- **Limit log growth.** The watcher logs to stdout. Route container logs to your platform's log storage with rotation; the process itself keeps no log files.

## Honest limits

- The watcher holds the Docker socket read-only and signals only. It never restarts containers, so production safety still depends on each subscriber acting correctly on signals and on receptors using the `freeze` failure mode for roles where a false healthy is dangerous.
- Authentication is a single shared bearer token. There is no per-client identity, no revocation list, and no TLS in-process. Multi-tenant or internet-facing deployments need a proxy in front.
- The 256 MB example limit suits the observed footprint (about 25 MB resident for the watcher process plus the interpreter). A fleet with very large retained signal history may need more; watch `/metrics` before raising limits.
- Self-termination covers a stale event loop. It does not cover a hung Docker socket or a dead Redis; those surface as logged errors and stale health, which is why external alerting on `/health` matters.

## See also

- [Failure behaviour](failure-behaviour.md) for failure modes and backpressure.
- [Performance and memory](performance-and-memory.md) for footprint measurements.
- [Reference](../reference/reference.md) for every configuration value.
