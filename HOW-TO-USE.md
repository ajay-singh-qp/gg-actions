# How to use gg-actions

Requirements: Go 1.22+, Docker (daemon running). Design details are in `SPEC.md`.

## Build and test

```sh
go build -o gg ./cmd/gg
go test -race ./...                         # unit tests, no Docker needed
go test -tags integration ./internal/exec   # real containers (pulls alpine)
```

## Write a pipeline

```yaml
name: demo
jobs:
  clone:
    image: alpine/git:2.45.2
    run: git clone --depth 1 "$REPO_URL" /workspace/repo
    workspace: rw          # default ro
    network: true          # default: no network
  scan:
    needs: [clone]         # runs only after clone succeeds
    image: zricethezav/gitleaks:v8.18.4
    run: gitleaks detect --source /workspace/repo --no-git
  deploy:
    needs: [scan]          # skipped if scan fails
    image: alpine:3.19
    run: cat /run/secrets/aws_deploy/AWS_KEY > /dev/null && echo deploying
    secrets: [aws/deploy]  # vault paths
    timeout: 120s          # default 5m
```

Job fields: `image`, `run` (required), `needs`, `secrets`, `network`, `timeout`, `allow_failure`, `retries` (exponential backoff 1s→10s), `workspace` (`ro`|`rw`), `user` (default `65534:65534`).
`run` executes via `sh -c`. `$REPO_URL` is set from `-repo`. Workspace is `/workspace`; write reports to `/out`.
A failed job skips everything downstream, unless it has `allow_failure: true`.

Check a file: `./gg validate pipeline.yml` (catches unknown `needs`, cycles, missing fields). A full example is in `examples/security-gate.yml`.

## Run once

```sh
./gg run -repo https://github.com/org/repo.git -workers 4 -report report.json examples/security-gate.yml
```

Flags: `-repo`, `-workers` (default CPU count), `-report` (write JSON), `-db` (SQLite file for history, default in-memory).

Exit codes: `0` passed, `1` a check failed, `2` bad config, `3` infra error (Docker/Vault down, interrupted).

Every container runs with: no network (unless `network: true`), read-only root fs, all capabilities dropped, no-new-privileges, 256 pids, 512 MB, 1 CPU, non-root user.

## Secrets (Vault simulation)

The engine only holds a token. Secrets are leased per job, mounted read-only at `/run/secrets/<path with / → _>/<KEY>`, and revoked and wiped when the job ends. Job output is scrubbed of secret values (plain, base64, URL-escaped).

```sh
# 1. secrets.json: {"aws/deploy": {"AWS_KEY": "AKIA..."}}
export GG_VAULT_ADMIN=$(openssl rand -hex 16)
./gg vault serve -addr 127.0.0.1:8200 -seed secrets.json &

# 2. mint a run token allowed to read only aws/deploy
export GG_VAULT_TOKEN=$(./gg vault token -addr 127.0.0.1:8200 -policies aws/deploy -ttl 10m)
export GG_VAULT_ADDR=http://127.0.0.1:8200

# 3. run: jobs listing `secrets:` now work
./gg run -repo https://github.com/org/repo.git pipeline.yml

# 4. see who leased/revoked what (never contains values)
./gg vault audit -addr 127.0.0.1:8200
```

The Vault address and token come only from `GG_VAULT_ADDR` / `GG_VAULT_TOKEN`, never from a pipeline file. A job with `secrets:` and no token fails closed. If `serve` runs without `GG_VAULT_ADMIN`, it generates one and prints it.

## Server mode

```sh
export GG_SERVER_TOKEN=choose-a-long-random-string   # required
./gg serve -addr 127.0.0.1:8080 -workers 8 -db gg.db

curl -H "Authorization: Bearer $GG_SERVER_TOKEN" -X POST localhost:8080/runs \
  -d "$(jq -n --rawfile p pipeline.yml '{pipeline:$p, repo:"https://github.com/org/repo.git"}')"
# -> {"run_id":"ab12cd34ef56"}

curl -H "Authorization: Bearer $GG_SERVER_TOKEN" localhost:8080/runs/ab12cd34ef56
# -> status (running|passed|failed|error), per-job status, duration, log
```

All runs share one `-workers` slot pool. Anyone with the token can run containers on this host, so keep it on localhost or behind a firewall. `repo` must be an `https://` URL.

### GitHub webhook

```sh
export GG_WEBHOOK_SECRET=...   # same value as the webhook secret in GitHub
./gg serve -pipeline examples/security-gate.yml
```

Point a GitHub `push` webhook (content type JSON) at `/webhook/github`. Signatures are verified (HMAC-SHA256). The pipeline is always the operator's `-pipeline` file, never one from the pushed repo.

## Use cases

Verified = I ran it. The rest use images whose tags exist but I haven't run them end to end.

| # | Use case | How | Status |
|---|---|---|---|
| 1 | **Secret leak check** on a repo | `clone` → `gitleaks detect --source /workspace/repo --no-git`. Fails (exit 1) if anything leaks. Drop `--no-git` and the `--depth 1` clone to also scan history. | Verified |
| 2 | **Dependency vulnerabilities** | `trivy fs --exit-code 1 --severity HIGH,CRITICAL /workspace/repo` with `network: true` (needs its vuln DB). | Not run |
| 3 | **Dockerfile best practices** | `hadolint /workspace/repo/Dockerfile`. | Not run |
| 4 | **Full security gate** | `clone` → secret scan + dep scan + Dockerfile lint in parallel → `deploy` only if all three pass. See `examples/security-gate.yml`. A failed scan skips `deploy`. | Gate logic verified (tests); real scanners not run |
| 5 | **Deploy with short-lived credentials** | Add `secrets: [aws/deploy]` to the deploy job. The key is leased for that job only, mounted read-only, then revoked and wiped. Check `gg vault audit`. | Verified (integration test) |
| 6 | **Advisory checks that don't block** | `allow_failure: true` on a job. It reports `failed`, but downstream jobs still run. | Verified (unit test) |
| 7 | **Scan on every push** | `gg serve -pipeline <file>` plus a GitHub `push` webhook. | Webhook auth verified (unit test); not run against GitHub |
| 8 | **Scan many repos at once** | POST several runs to `gg serve`. They share one worker pool. | Verified (50-run test, fake jobs) |
| 9 | **Run untrusted code in a sandbox** | Any `run:` command gets no network, a read-only root fs, no capabilities, non-root user, and CPU, memory and time limits. Test it: `run: wget -T2 -qO- http://1.1.1.1` fails. | Verified (integration test) |
| 10 | **Retry flaky checks** | `retries: 2` retries with 1s, 2s, 4s... backoff. | Backoff verified (unit test) |
| 11 | **Measure scheduler performance** | `gg bench`. | Verified |
| 12 | **Keep a report** | `gg run -report report.json -db history.db`. | Verified |

Quick leak test (use case 1): plant a fake key and watch it fail.

```yaml
name: leak-test
jobs:
  plant:
    image: alpine:3.19
    workspace: rw
    run: |
      mkdir -p /workspace/repo
      echo 'aws_access_key_id = AKIAZ7VRSQ2NKX4HW5PL' > /workspace/repo/config.txt
  scan:
    needs: [plant]
    image: zricethezav/gitleaks:v8.18.4
    run: gitleaks detect --source /workspace/repo --no-git
```

Not supported: deploying to real targets beyond what your `run:` command does, matrix builds, caching between runs, a web UI, multiple machines.

## Benchmark the scheduler

```sh
./gg bench                                        # 1000-job random DAG, fake 5 ms tasks
./gg bench -jobs 5000 -workers 64 -task 10ms -density 0.005
```

Prints makespan vs. lower bound (scheduler overhead), throughput, speedup over sequential, and p50/p95 queue delay. No Docker needed.

## Optional: stronger isolation

`export GG_DOCKER_RUNTIME=runsc` runs containers under gVisor (must be installed and registered with Docker). Operator-only; pipelines can't set it.

## Known limits

Containers share the host kernel unless you use gVisor. Secret files live in a temp dir (not tmpfs; macOS has none) and are zeroed before deletion. Vault is in-memory and dev-grade, so don't point it at real secrets.

Server mode trusts everyone who holds `GG_SERVER_TOKEN`: a submitted pipeline can use any secret path the server's `GG_VAULT_TOKEN` allows, set `user: 0:0` and `network: true`, and choose its own `timeout` and `retries`. Give the server a Vault token scoped to only what you'd let those users read. Job logs are capped at 1 MiB when stored, not while the job runs.
