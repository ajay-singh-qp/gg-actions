# gg-actions — Security CI/CD Pipeline Orchestrator (spec)

Mini GitHub Actions for security-policy checks. Single Go binary. DAG scheduler, Docker-isolated tasks, Vault-style short-lived secret injection.

## 1. Goals / non-goals

**Goals**
1. Run a pipeline (YAML) against a repo: clone → secret scan / dep scan / Dockerfile lint → gate → deploy.
2. Real DAG scheduling: dependency resolution, bounded parallelism, failure propagation.
3. Every task in a locked-down container.
4. Secrets: engine holds only a token. Secret reaches container short-lived, dies when task ends.
5. Measurable: `gg bench` produces throughput + latency numbers for the interview claim.

**Non-goals (v1)** — multi-node workers, web UI, real Vault, matrix builds, caching, Firecracker/VMs, GitHub webhook auth. Add when a milestone below says so.

## 2. Decisions (and the shape rejected)

| Decision | Chosen | Rejected | Why |
|---|---|---|---|
| Language | Go | Python | goroutines/channels fit scheduler; static binary; stdlib `os/exec`, `net/http`, `encoding/json` cover everything |
| Docker access | shell out to `docker` CLI | Docker SDK | no dep; flags are the security config, readable |
| State owner | **one scheduler goroutine** owns all run/job state; workers only report results over a channel | shared map + mutex | one owner, no races, easy to test |
| Persistence | SQLite (`modernc.org/sqlite`, pure Go) for runs/jobs/logs | in-memory only | restart-safe, queryable reports. Only dep besides a YAML lib |
| Vault | separate `gg vault` process over HTTP, in-memory store | in-process package | "engine only has a token" must be true across a process boundary or the demo is fake |
| Secret delivery | tmpfs-backed file mount, not env | `-e VAR=...` | env leaks in `docker inspect` and `/proc` of child procs |

Deps: `gopkg.in/yaml.v3`, `modernc.org/sqlite`. Nothing else.

## 3. Architecture

```
 gg run / POST /runs
        │
   ┌────▼─────┐  parse+validate  ┌──────────┐
   │ pipeline │─────────────────▶│   DAG    │  Kahn topo-sort, cycle error
   └──────────┘                  └────┬─────┘
                                      │
                           ┌──────────▼───────────┐
                           │  Scheduler (1 goroutine, owns state)
                           │  ready-queue (buffered chan)
                           └───┬──────────────▲───┘
                       task    │              │ result
                               ▼              │
                      ┌─────────────────────────────┐
                      │ Worker pool (N goroutines)  │
                      │  1. vault: unwrap → lease   │
                      │  2. write secrets to tmpfs  │
                      │  3. docker run (hardened)   │
                      │  4. revoke lease, rm tmpfs  │
                      └──────┬──────────────┬───────┘
                             │              │
                        ┌────▼───┐     ┌────▼────┐
                        │ Docker │     │  Vault  │ (separate process)
                        └────────┘     └─────────┘
```

Packages (keep flat; split only when a file passes ~400 lines):
```
cmd/gg/main.go          subcommands: run, vault, bench, report
internal/pipeline/      YAML types + validate
internal/dag/           graph, topo order, cycle detect
internal/sched/         scheduler loop, worker pool
internal/exec/          docker runner, secret mount
internal/vault/         server + client
internal/store/         sqlite
internal/report/        terminal + JSON + exit code
```

## 4. Pipeline format

```yaml
name: security-gate
jobs:
  clone:
    image: alpine/git:2.45.2
    run: git clone --depth 1 "$REPO_URL" /workspace
    network: true
  secret-scan:
    needs: [clone]
    image: zricethezav/gitleaks:v8
    run: gitleaks detect --source /workspace --no-git --report-format json --report-path /out/report.json
  dep-scan:
    needs: [clone]
    image: aquasec/trivy:0.50.0
    run: trivy fs --exit-code 1 --severity HIGH,CRITICAL /workspace
    network: true            # needs vuln DB; the only opt-in
  dockerfile-lint:
    needs: [clone]
    image: hadolint/hadolint:v2
    run: hadolint /workspace/Dockerfile
  deploy:
    needs: [secret-scan, dep-scan, dockerfile-lint]   # runs only if ALL succeeded
    image: amazon/aws-cli:2
    run: aws s3 sync /workspace/dist s3://$BUCKET
    network: true
    secrets: [aws/deploy]    # vault path
    timeout: 120s
```

Job fields: `image`, `run`, `needs[]`, `secrets[]`, `network` (default `false`), `timeout` (default 5m), `allow_failure` (default false), `retries` (default 0).
Validation errors (all fail fast before any container starts): unknown `needs`, cycle (print the cycle path), missing image/run, duplicate job.

Vault address and token come only from the operator environment (`GG_VAULT_ADDR`, `GG_VAULT_TOKEN`), never from the pipeline file, so a pipeline author cannot redirect the token.

## 5. DAG scheduler

State per job: `pending → ready → running → {succeeded, failed, skipped, timed_out}`.

Algorithm (scheduler goroutine, event loop):
1. Compute `indegree[job]` from `needs`. Jobs with 0 → `ready`, push on `readyQ` (buffered chan, cap = number of jobs; this is the "queue buffering").
2. Workers pull from `readyQ`, run, send `Result{job, status}` on `resultQ`.
3. On result: mark state; if success (or `allow_failure`), decrement indegree of dependents; any that hit 0 → ready. If failure: mark all transitive dependents `skipped` (BFS), do **not** run them.
4. Done when no job is `pending/ready/running`. Run status = failed if any non-`allow_failure` job failed.
5. Cancellation: `context.Context` on run; SIGINT cancels, workers `docker kill` their container by name (`gg-<runid>-<job>`).

Global concurrency: `--workers N` (default `runtime.NumCPU()`). Multiple runs share one pool (v1: `gg run` is one run per process; M4 adds server mode with many runs per pool, FIFO across runs).

Gate semantics = DAG semantics: "deploy only after scans pass" is just `needs` + skip-on-failure. No special gate type.

## 6. Isolation (per task)

`docker run` flags, built in one function, covered by a test asserting the exact arg list:
```
--rm --name gg-<run>-<job>
--network none                      (unless job.network: true)
--read-only --tmpfs /tmp
--cap-drop ALL --security-opt no-new-privileges
--pids-limit 256 --memory 512m --cpus 1
--user 65534:65534                  (override per job if image needs root)
-v <workdir>:/workspace             (rw for clone, :ro for scanners)
-v <secretdir>:/run/secrets:ro
```
Workspace is a host temp dir per run; shared between jobs by bind mount; deleted at run end. Scanners get `:ro` except an `/out` dir for reports.

Known ceiling: containers share the host kernel. Firecracker/gVisor is a later milestone, swap is confined to the arg builder.

## 7. Vault simulation

Process `gg vault` (HTTP, in-memory, dev-mode seeded from a local JSON file at start). Concepts borrowed from real Vault: tokens, policies, leases, response-wrapping.

Endpoints:
| Endpoint | Purpose |
|---|---|
| `POST /v1/auth/run-token` (admin) | mint **run token**: TTL = run budget, policy = set of allowed secret paths for this pipeline |
| `POST /v1/lease` `{path}` + run token | issue **task lease**: returns `{lease_id, data, expires_at}`. Fails if path not in token policy. TTL = job timeout + 10s |
| `POST /v1/revoke` `{lease_id}` | invalidate immediately |
| `GET /v1/audit` | append-only log: who/what path/when/lease/revoked |

Flow per job with `secrets: [...]`:
1. Worker presents run token → gets lease per path.
2. Writes `data` to `<secretdir>/<name>` (mode 0400, dir on tmpfs/`mktemp -d` under `$TMPDIR`, 0700). Mounts `:ro`.
3. Container exits (any status, incl. timeout/kill) → `defer`: revoke lease, `rm -rf` secretdir, zero the in-memory buffer.
4. Lease past `expires_at` is rejected by the vault regardless of revoke. Crash safety net.

Guarantees tested: (a) engine process memory/config/DB never contains secret values (log + DB scrubber test greps for the seed values), (b) lease unusable after revoke, (c) out-of-policy path → 403, (d) secret not in `docker inspect` output, (e) secret value in task stdout is redacted from stored logs (exact-match mask).

Out of scope: encryption at rest, unseal/shards, dynamic secrets, HA.

## 8. Reporting

- Terminal: live table (job, status, duration), failed job log tail.
- `report.json`: run id, per-job status/exit code/duration/log path, findings parsed from gitleaks/trivy JSON when present (count by severity).
- Exit code: 0 pass, 1 policy failure, 2 pipeline/config error, 3 infra error (docker/vault unreachable). Distinguishing 1 vs 3 matters for CI use.
- Logs stored in SQLite, capped at 1 MiB per job.

## 9. Metrics for the interview claim

Don't invent X. Produce them with `gg bench`:
- **Scheduler overhead benchmark**: synthetic DAGs (chain, wide fan-out, diamond layers, random DAG) with a fake executor (`sleep d`). Report: tasks/sec at N workers, p50/p95 *queueing delay* (ready→running), scheduler overhead = makespan − critical-path length.
- **Real-container benchmark**: same pipeline repeated R runs concurrently with real alpine tasks; report end-to-end p50/p95 and max concurrent containers sustained.
- Compare: sequential vs DAG-parallel makespan on the example pipeline (speedup number).

Target claims to verify (revise to measured): 1000-job random DAG scheduled with <50 ms total overhead; 50 concurrent runs without lost/duplicated tasks (assert exactly-once in test).

## 10. Testing

Unit (no Docker): dag (topo, cycle, skip propagation), scheduler with fake executor (ordering invariants: no job starts before all deps succeeded; concurrency never exceeds N; failure skips dependents), vault (policy, TTL, revoke), arg builder golden test, redaction.
Integration (Docker required, build tag `integration`): the example pipeline against a fixture repo with a planted fake AWS key, a vulnerable `requirements.txt`, and a bad Dockerfile → expect secret-scan, dep-scan, lint fail and deploy `skipped`; clean fixture → deploy runs and receives the secret, secret gone after.
Property test: random DAGs, check scheduler invariants hold.

## 11. Milestones

| M | Deliverable | Done when |
|---|---|---|
| M1 | pipeline parse + DAG + scheduler + fake executor, `gg bench` synthetic | invariant tests + property test green; bench numbers printed |
| M2 | Docker executor + hardened flags + clone/scan jobs | integration fixture fails/passes as expected |
| M3 | Vault server/client + lease flow + redaction + audit | tests (a)–(e) in §7 green; demo script shows lease revoked after deploy |
| M4 | SQLite store, report.json, exit codes, `gg serve` (`POST /runs`, many runs one pool) | 50 concurrent runs test exactly-once |
| M5 (optional) | gVisor/Firecracker runtime flag, retries/backoff, GitHub webhook trigger | — |

Build M1 first: it is the part interviewers probe, and it needs no Docker.

## 12. Risks / open questions

- Scanner images need network for DB/clone → the only `network: true` jobs; document as the explicit exception. Pre-pulling images in M2 to keep latency numbers honest (exclude pull time, report it separately).
- Docker Desktop on macOS: tmpfs/bind-mount paths must be under shared dirs (`$TMPDIR` is fine). Verify at M2 start.
- Retries + leases: each attempt gets a fresh lease (never reuse).
- Decision needed from you: private repo clone auth — recommend a vault secret `git/token` used by `clone` (nice demo of the secret flow). Default to that unless you say otherwise.
