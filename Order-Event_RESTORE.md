# Order-Event restoration guide | Commerce Pulse

Windows 11 · PowerShell · 2026-12-19

**CONDITIONALLY SAFE TO DELETE** for a fresh synthetic demo. Preserve this revised guide outside the checkout first. The tested demo needs no historical database, Kafka archive, logs or old API key. Follow sections 9–14 on a fresh machine. Running the standard Compose file on the original host could reuse old storage or collide with existing services.

## 1. Project overview

Commerce Pulse is the application in the Order-Event repository. It generates synthetic e-commerce traffic, records even malformed orders, cleans and aggregates data hourly and streams a scored live feed. A clean demo can generate new traffic. Reproducing the historical run needs separate data.

## 2. Architecture and technology stack

| Compose service and fixed container name | Implementation and dependencies |
|---|---|
| kafka | apache/kafka:3.7.0, single KRaft broker/controller, plaintext, topic auto-creation, no ZooKeeper |
| postgres | postgres:16, warehouse and Airflow metadata cluster |
| producer | ./producer/Dockerfile runs python -u producer.py with Faker 25.9.1 after Kafka is healthy |
| consumer | ./consumer/Dockerfile runs python -u consumer.py after Kafka and Postgres are healthy. landing-loader group starts at earliest without offsets |
| pulse | ./pulse/Dockerfile runs uvicorn main:app --host 0.0.0.0 --port 8090 after both are healthy. One process owns the pulse-live group, WebSocket clients and in-memory fraud rules |
| airflow-init | apache/airflow:2.9.3-python3.11 runs migrations and user creation after Postgres is healthy |
| airflow-webserver, airflow-scheduler | Same Airflow image, webserver and scheduler commands wait for successful init and healthy Postgres. LocalExecutor runs airflow/dags/order_events_etl.py hourly without catchup |

Each app builds from its own folder on python:3.11-slim using pip and requirements.txt. All pin kafka-python 2.0.2. Consumer and Pulse pin psycopg2-binary 2.9.9. Pulse adds FastAPI 0.111.0, Uvicorn standard 0.30.1 and HTTPX 0.27.0. The image supplies Airflow, Pendulum and its DB driver. Pulse serves static/index.html (HTML/CSS/JS) directly. No Node build, host Java, GPU, Celery or extra worker installation.

## 3. GitHub repository information

Origin https://github.com/Kalp-Shah9820/Order-Event.git  
Local main tracks origin/main. Local HEAD, live remote HEAD, remote main and independent clone all resolved to `23b92e0d0b6bf90a7e2a36c424685a6ab081bbbc`. Remote default main. No other advertised branches or tags. One local branch, zero ahead or behind, no stash, submodules or LFS objects found.

## 4. GitHub completeness audit

A fresh clone of the live main branch contained all 29 tracked files. Since 2cd1ade, GitHub gained test_fraud_metrics.py, RESUME_METRICS.txt, VERIFIED_METRICS.md, New_App_Intake_Sheet.md and the prior Order-Event_RESTORE.md. Application code and infrastructure did not change. The tree was clean before this revision. Only .env, Airflow logs and Python caches were ignored locally. The updated guide still needs an external copy or separately approved publication.

The README quick start omits the mandatory .env copy. Its Unix SQL redirection does not work in PowerShell. Root .dockerignore does not protect child contexts. Keep secrets outside the Pulse build folder. There is no full dependency lock or CI deployment. Tags and indirect Python dependencies may change.

## 5. Software prerequisites

Use Windows 11 x64 with virtualization enabled, administrative access for installation, WSL 2, Docker Desktop in Linux container mode, modern Compose v2 or newer, Git, **PowerShell 7.4+**. Audit Compose was 5.1.4. Use an isolated trusted machine with inbound access blocked because the demo publishes ports on all interfaces and includes fixed development credentials. Allow disk space for several GB of images plus builds, and data.

**Use CPython 3.11 for the application.** Docker provides it in all three app images and Airflow. No host Python or venv is required. The pinned kafka-python 2.0.2 failed on Python 3.12.6 with missing kafka.vendor.six.moves despite successful dependency installation. Python 3.11.16 passed imports.

## 6. Required environment variables

Copy .env.example to .env in the root. The ignored local file differed only on GEMINI_API_KEY, which was populated. Never print rendered Compose configuration or share environment dumps. If enabling AI later, obtain a replacement through the authorized Google AI Studio account. Keep it empty during recovery.

| Names | Function and example defaults |
|---|---|
| KAFKA_BOOTSTRAP, KAFKA_TOPIC | kafka:9092 and order-events inside Compose |
| EVENTS_PER_SECOND, MALFORMED_RATE, DUPLICATE_RATE | 5, 0.10, 0.10 |
| POSTGRES_HOST, POSTGRES_PORT, POSTGRES_DB, POSTGRES_USER | postgres, 5432, orders_db, postgres |
| POSTGRES_PASSWORD | Cluster initialization and app access. Keep the supplied template aligned with Airflow on the isolated demo |
| POSTGRES_HOST_PORT, PULSE_HOST_PORT | Host 5440 and 8090 |
| AIRFLOW_UID | Container UID 50000 |
| _AIRFLOW_WWW_USER_USERNAME, _AIRFLOW_WWW_USER_PASSWORD | Initial UI account. Read locally from the template or set privately before initialization |
| GEMINI_API_KEY, GEMINI_MODEL | Optional AI access and model alias gemini-flash-lite-latest |

Optional app overrides CONSUMER_GROUP and PULSE_GROUP select offset groups. AI_ROW_CAP and AI_STATEMENT_TIMEOUT_MS default to 500 and 4000. ETL_BATCH_LIMIT defaults to 5000 in the DAG and would need injecting into Airflow's shared environment. Airflow does not consume the app env_file. Compose fixes AIRFLOW__DATABASE__SQL_ALCHEMY_CONN, warehouse credentials, AIRFLOW__WEBSERVER__SECRET_KEY, LocalExecutor, examples off, DAGs unpaused and config exposure on. Changing only the DB password in .env breaks alignment. Coordinate any hardening separately before network exposure. Avoid shell overrides.

## 7. External service dependencies

GitHub access, Docker Hub and PyPI for clean builds. Optional POST /api/ask contacts generativelanguage.googleapis.com over HTTPS for Gemini generateContent. Confirm authorization, quota and model availability separately before sending questions or data. No external database required.

## 8. Data and model backup inventory

The recovery goal is a functioning demo with new records. Historical values are nondeterministic and have been excluded from preservation by the owner.

| Component | Generator and observed evidence | Fresh-start decision |
|---|---|---|
| Schema | postgres/init.sql creates the airflow DB and warehouse tables on first startup | Recreate from GitHub |
| Kafka | producer/producer.py builds random UUIDs, Faker names, timestamps and catalog items, deliberately introducing defects and duplicates. pulse/simulate.py can publish synthetic fraud bursts | Recreate broker, topic and groups |
| raw_order_events | consumer/consumer.py writes JSON and Kafka coordinates before committing offsets | Regenerate |
| orders and etl_run_log | order_events_etl validates, deduplicates, marks raw rows processed and writes per-run statistics | Run the DAG |
| Airflow | Migrations and init create schema and administrator. Scheduler, UI and tasks produce metadata | Regenerate defaults and new history |
| Logs, offsets, rolling fraud scores, old key | Historical or replaceable | No backup required |

**Original data checks.** A read-only mount of the stopped project's PostgreSQL volume fed an isolated in-memory copy. All queries ran on that copy. There were 284,697 raw records on order-events partition 0 with distinct offsets 0–284696. All checked keys, top-level fields, currency, user ID ranges and SKU patterns were consistent with the generators. The 28,546 extra-field cases were recognized _defect tags. Every one of 124,723 clean orders had a matching raw order ID. The 32 ETL reports summed to 124,723 loaded orders. No extra database, nonstandard role or extra warehouse table was found.

Airflow contained one user, one pool, 33 DAG runs, zero variables, zero connections and no other DAG IDs. Fresh initialization also created one user and no connections or variables. No custom integration was evident. Individual UI changes and the origin of each account setting cannot be inferred from those counts.

**Kafka discrepancy.** Only order-events and Kafka's internal metadata and offset directories were observed. A read-only stream of the stopped broker's /tmp/kafka-logs/order-events-0 contained 284,661 sequential readable events through offset 284660, including 28,543 defect tags. No tested key, catalog or field checks failed. The segment ended in zero padding. PostgreSQL had 36 more offsets than the readable broker log. Cause unknown. Exact historical replay is unverified and outside this recovery goal. The broker and DB accept other writers, so format consistency cannot authenticate every event's origin.

**Old bind paths.** Docker recorded C:\Users\Kalp Shah\Desktop\Order-Event as the old root. Its postgres\init.sql, airflow\dags and airflow\logs paths were absent. The parent contained only the nested checkout. GitHub contains postgres/init.sql and airflow/dags/order_events_etl.py and both ran successfully. No extra file remained at those old paths. Files removed before inspection cannot be reconstructed from that observation.

## 9. Complete fresh installation guide

On a **different, clean Windows machine**, use elevated PowerShell with Windows Package Manager. Follow installer prompts, reboot as required, finish WSL initialization and accept Docker Desktop terms if authorized.

```powershell
wsl --install --no-distribution
winget install --exact --id Git.Git
winget install --exact --id Microsoft.PowerShell
winget install --exact --id Docker.DockerDesktop
```

Open a new PowerShell 7.4+ session after reboot. Start Docker Desktop with the WSL 2 backend and wait for Linux engine readiness.

```powershell
wsl --update
Start-Process "$env:ProgramFiles\Docker\Docker\Docker Desktop.exe"
```

```powershell
$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $true
git --version
docker version
docker info --format '{{.OSType}}'
docker compose version
Set-Location $HOME
if (Test-Path .\Order-Event) { throw 'Use an empty destination' }
git clone --branch main https://github.com/Kalp-Shah9820/Order-Event.git Order-Event
Set-Location .\Order-Event
git switch --detach 23b92e0d0b6bf90a7e2a36c424685a6ab081bbbc
git fsck --full
Copy-Item .env.example .env
New-Item -ItemType Directory -Force airflow/logs | Out-Null
$env:COMPOSE_PROJECT_NAME = 'order-event'
docker compose config --quiet
docker compose config --services
```

Expect linux and eight services. Authenticate through Git Credential Manager if needed. Leave GEMINI_API_KEY blank. No historical files are needed.

## 10. Docker restoration guide

Use the project root in the same shell throughout. Check for conflicts even if another project name was used. Fixed container names override Compose isolation.

```powershell
docker ps -a --format '{{.Names}}'
docker volume ls
docker network ls
Get-NetTCPConnection -State Listen | Where-Object LocalPort -In 5440,8080,8090,9092
```

Stop here on any name, volume, network or port conflict. Require a clean Docker host with no order-event_pgdata, order-event_default or old containers. A different Compose project name alone does not avoid fixed container names.

```powershell
docker compose pull postgres kafka airflow-init airflow-webserver airflow-scheduler
docker compose build --pull producer consumer pulse
if ((docker volume ls -q) -contains 'order-event_pgdata') { throw 'Expected empty Docker host' }
docker compose create --no-build --pull never
docker compose ps -a
```

Compose creates order-event_default, order-event_pgdata and anonymous Kafka mounts. The project binds ./postgres/init.sql read-only to /docker-entrypoint-initdb.d/init.sql and ./airflow/dags and ./airflow/logs to their /opt/airflow counterparts. The Kafka image stores active data in the container layer under /tmp/kafka-logs. Recreate both storage systems together for a clean demo. Mixing a new broker with an old warehouse can silently skip reused offsets.

## 11. Database restoration guide

Run the following in the new clone. Postgres runs init.sql automatically on empty pgdata. Kafka initializes KRaft automatically. No dump, manual schema creation or topic seed is needed.

```powershell
docker compose start postgres kafka
$ready = $false
foreach ($i in 1..60) {
    $states = @(docker inspect postgres kafka --format '{{.State.Health.Status}}')
    if ($states.Count -eq 2 -and ($states -join ',') -eq 'healthy,healthy') { $ready = $true; break }
    Start-Sleep 3
}
if (!$ready) { docker compose logs --tail 60 postgres kafka; throw 'Check services' }
docker compose exec -T postgres psql -U postgres -d orders_db -Atc 'SELECT (SELECT count(*) FROM raw_order_events),(SELECT count(*) FROM orders),(SELECT count(*) FROM etl_run_log);'
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list
docker compose start airflow-init
if ((docker wait airflow-init) -ne '0') { throw 'Airflow init failed' }
$admins = docker compose exec -T postgres psql -U postgres -d airflow -Atc 'SELECT count(*) FROM ab_user;'
if ($admins -ne '1') { throw 'Check Airflow migrations and initial account' }
```

Expect 0|0|0 before ingestion and no order-events topic yet. Stop if you see historical rows. Airflow init runs airflow db migrate and attempts account creation. Its shell tolerates account creation failure, so the account check matters.

## 12. Model and dataset restoration

No local weights, checkpoints, embeddings, vector DB, Redis, SQLite, uploaded media, curated training data or model downloads were found. Fraud scoring uses in-memory rules and rolling statistics. These reset on restart. Faker generates new orders, including malformed and duplicate traffic. Gemini is optional and external.

## 13. Application execution commands

After section 11, start the writers and dashboard. Confirm new orders before testing the DAG.

```powershell
docker compose start consumer producer pulse
Start-Sleep 30
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list
docker compose exec -T postgres psql -U postgres -d orders_db -c 'SELECT count(*) FROM raw_order_events;'
Invoke-RestMethod http://localhost:8090/api/health
```

Wait for order-events and a positive count. Retry checks if still starting. For a one-time pipeline check before the scheduler starts, use a new test run date in UTC. This writes only to the fresh demo.

```powershell
$runDate = [DateTime]::UtcNow.AddDays(-1).ToString('yyyy-MM-dd')
docker compose run --no-deps --entrypoint airflow airflow-init dags test order_events_etl $runDate
docker compose exec -T postgres psql -U postgres -d orders_db -c 'SELECT raw_scanned,loaded,dropped_bad,duplicates FROM etl_run_log ORDER BY run_id DESC LIMIT 1;'
docker compose start airflow-webserver airflow-scheduler
docker compose ps -a
docker compose logs --tail 40 producer consumer pulse airflow-scheduler
```

Expect a successful DAG run and positive loaded count. The scheduler runs hourly. Open the dashboard and Airflow after web startup.

## 14. Testing and verification

On a disposable restoration copy after startup, expect seven running services plus completed init and the exited DAG test container. Review logs locally for errors without sharing secrets.

```powershell
Invoke-RestMethod http://localhost:8090/api/health
Invoke-RestMethod http://localhost:8090/api/summary
Invoke-RestMethod http://localhost:8080/health
docker compose exec -T airflow-scheduler airflow dags list-import-errors
docker compose exec -T airflow-scheduler airflow dags list | Select-String order_events_etl
docker compose exec -T postgres psql -U postgres -d orders_db -c 'SELECT count(*) FROM raw_order_events;'
Start-Sleep 10
docker compose exec -T postgres psql -U postgres -d orders_db -c 'SELECT count(*) FROM raw_order_events;'
docker compose exec -T airflow-scheduler airflow dags trigger order_events_etl
```

Expect Pulse status ok, ai_enabled false with blank key, healthy metadata DB and scheduler, no DAG import errors, increasing raw count and live dashboard events. Wait for DAG success in Airflow then run

```powershell
docker compose exec -T postgres psql -U postgres -d orders_db -c 'SELECT count(*) FROM orders; SELECT * FROM etl_run_log ORDER BY 1 DESC LIMIT 3;'
Get-Content -Raw sql/analytics.sql | docker compose exec -T postgres psql -v ON_ERROR_STOP=1 -U postgres -d orders_db
Invoke-RestMethod http://localhost:8090/api/etl-runs
```

Expect populated orders and ETL history. Run the tracked fraud test, using the running Pulse container without installing Python on Windows

```powershell
Get-Content -Raw test_fraud_metrics.py | docker compose exec -T pulse python -c "import sys,types; p=types.ModuleType('pulse'); p.__path__=['/app']; sys.modules['pulse']=p; exec(sys.stdin.read())"
```

Expect 21/21. With host Python 3.11 also possible via `py -3.11 -B test_fraud_metrics.py`. This fixture result does not measure production accuracy.

## 15. Expected application URLs and ports

Dashboard http://localhost:8090/ · OpenAPI http://localhost:8090/docs · feed ws://localhost:8090/ws · Airflow http://localhost:8080/ · Postgres localhost:5440 to 5432. Kafka publishes 9092 but advertises kafka:9092 internally. Use container CLI. Port 9093 is internal controller traffic. Pulse /api/simulate/fraud publishes test events. Avoid it and /api/ask during verification.

## 16. Troubleshooting

* Missing .env or invalid binds — use the clone root and section 9. Verify init.sql is a file. Allow Docker Desktop access to this folder.
* Port collision — change POSTGRES_HOST_PORT or PULSE_HOST_PORT before creating containers. Resolve fixed port/name conflicts on a separate machine. Never remove unrelated services.
* Import error kafka.vendor.six.moves — use Python 3.11. A successful pip check alone missed this on 3.12.
* Healthy API but no orders — inspect consumer logs, topic and DAG. One run selects at most 5000 rows against roughly 18000 generated per hour at defaults. Expect backlog. Check paused state and trigger as needed on the copy.
* Broker missing after recreation — raw rows are unique on topic, partition and offset. Reusing offsets from zero can silently skip inserts. Restore matched backups or use a distinct new topic for future data after review.
* Airflow login or connection failure — check init output, historical users and fixed Compose credentials. Inspect `docker compose logs --tail 100 airflow-webserver airflow-scheduler`. Exit 137 alone does not establish why a service stopped.

## 17. Safe shutdown and restart

On the restored machine only, stop generation first, allow consumer lag to drain and wait for active tasks to finish.

```powershell
docker compose stop producer
docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group landing-loader
docker compose stop consumer pulse airflow-scheduler airflow-webserver
docker compose stop -t 90 kafka postgres
```

Restart via `docker compose start postgres kafka`, wait for healthy, then `docker compose start airflow-webserver airflow-scheduler producer consumer pulse`. Repeat section 14. Avoid down, forced recreation or upgrades until broker storage has been migrated or backed up again.

## 18. Project-specific Docker cleanup commands

**Future old-host cleanup only, after section 23 and a separate deletion decision. Never run during audit.** Original paths moved. Use exact original IDs and labels, with services already stopped. Never run this on the recovered host. Confirm only expected mounts are present using `docker inspect kafka postgres --format '{{json .Mounts}}'` and recheck sizes with `docker system df -v`. Unidentified dangling volumes are excluded. No other container was observed using the project network or four mounts. postgres:16 is shared with another project and must remain.

```powershell
$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $true
$old = '10ff62baeaa2','435bd39d55f2','45e9617a7fd3','dc5bbb86ea5d','3c4eb883d97b','bb106403614c','4ccc081b3d39','3cf83d29d308'
foreach ($id in $old) {
  $c = docker inspect $id | ConvertFrom-Json
  if ($c.State.Status -ne 'exited' -or $c.Config.Labels.'com.docker.compose.project' -ne 'order-event') { throw "Review $id" }
}
docker volume inspect order-event_pgdata --format '{{json .Labels}}'
docker network inspect order-event_default --format '{{.Name}}'
```

Confirm the network is order-event_default and the volume label is order-event. The isolated audit containers may still reference the application images. Skip image removal while they do. The next step destroys the Kafka writable layer and attached anonymous volumes. Removing pgdata separately destroys both databases.

```powershell
docker container rm -v $old
docker network rm order-event_default
docker volume rm order-event_pgdata
foreach ($tag in 'order-event-pulse:latest','order-event-consumer:latest','order-event-producer:latest') {
    if (!(docker ps -aq --filter "ancestor=$tag")) { docker image rm $tag }
}
```

Optional only after confirming no other project depends on either image, including stopped containers and other Compose configurations

```powershell
docker ps -a --filter ancestor=apache/kafka:3.7.0
docker ps -a --filter ancestor=apache/airflow:2.9.3-python3.11
```

If both lists are empty and tags still refer to the audited images, `docker image rm apache/kafka:3.7.0 apache/airflow:2.9.3-python3.11`. Leave shared layers, other volumes, networks and global build cache alone.

## 19. Local files safe to delete

Bytecode and __pycache__ are regenerable. Source was recoverable at audit time. Keep the complete folder until section 23 passes. No local venv found. The checkout before this guide totaled 3,620,266 logical bytes including 3,358,358 bytes under airflow/logs. No reparse points observed. Allocation and hard-link savings were not measured.

Approximate Docker logical savings for the original stack are 360 MB PG, 457 MB container layers including 185 MB Kafka, and 190 MB unique app image layers, about 1.0 GB combined. Optional unshared Kafka and Airflow image layers add about 2.62 GB. Shared Python layers may add some space if no longer referenced. Excludes shared Postgres, unspecified caches and unrelated volumes. Docker Desktop virtual disk space may stay allocated on Windows. Separate temporary audit clone and environments measured about 180 MB logical outside this project and were left intact. The separate December 19 test resources are excluded from this estimate.

## 20. Files and data that must be preserved

Keep access to GitHub and preserve this revision of the guide. Commit 23b92e0 contains the previous version. No old database, volumes, offsets, log files, API keys, evaluation files outside Git or other private inputs were identified as prerequisites. Replace or revoke the old optional key through its provider as appropriate. Do not share .env.

From the original checkout, use an existing external archive directory. This optional command refuses to overwrite another copy.

```powershell
$folder = (Resolve-Path (Read-Host 'Existing external archive directory')).Path
$dest = Join-Path $folder 'Order-Event_RESTORE.md'
[IO.File]::Copy((Resolve-Path .\Order-Event_RESTORE.md).Path, $dest, $false)
if ((Get-FileHash $dest).Hash -ne (Get-FileHash .\Order-Event_RESTORE.md).Hash) { throw 'Guide copy mismatch' }
```

## 21. Restoration verification results

**Executed on December 19.** Live GitHub main matched local HEAD. A new remote clone at 23b92e0 passed Compose validation with .env.example copied to .env. The tracked fraud suite passed 21/21. A separate Compose project, oefreshf716, used a new network with no external access, no published ports, fresh volumes and resource limits. It used cached images with the cloned Python service folders mounted read-only over /app. Fixed container names were removed from the test configuration. No original service was started or stopped.

| Check | Observed result |
|---|---|
| PostgreSQL 16 and Kafka 3.7.0 | Both healthy, three empty warehouse tables and empty initial topic list |
| Producer and consumer | New order-events and internal offset topic, raw rows grew from 0 to 52 to 155 |
| Airflow init | Exit 0, metadata tables and one user verified |
| Airflow CLI dags test | Successful. 155 scanned, 124 loaded, 16 malformed and 15 duplicates. SQL confirmed 124 orders |
| Pulse | Live internal HTTP 200 for dashboard and health status ok with AI disabled |
| Original state | Section 8 aggregate checks. First Kafka parser stopped at zero padding. Revised parser confirmed the remaining bytes were zero |
| Earlier independent dependency check | Uncached install and imports passed on Windows Python 3.11.16 for unchanged requirements. Python 3.12.6 Kafka import failed |

**Not tested** on a blank Windows installation, with new image pulls/builds, host port publishing, browser WebSockets, Airflow webserver or scheduled execution, restart or paid AI. The CLI test exercised the actual DAG and warehouse. No historical restore was attempted.

The test clone remains at %TEMP%\oe-fresh-23b92-f716. All nine newly created containers are exited, including oefreshf716-origincheck and oefreshf716-defectcheck. The latter used transient memory for database checks. Producer, consumer and Kafka exited 137 during requested test shutdown, so graceful restart is unverified. The test network, anonymous volumes and oefreshf716_pgdata (75.45 MB) remain. No cleanup was executed. The original eight services remained exited and the running Structural_RAG services remained up.

## 22. Outstanding blockers and unresolved issues

The only identified local preservation requirement for this scope is the revised guide. There is no evidence of an irreplaceable application dataset. Aggregate and format checks cannot rule out manual edits that mimic generated records. Do not rely on the demo for exact history. A complete cold rebuild and scheduled operation remain unverified.

## 23. Final archival checklist

- [x] Confirm runtime files, local additions and tests in a new GitHub clone.
- [x] Check old bind paths, warehouse, Airflow configuration and broker records.
- [x] Start from empty storage, ingest new events, run the DAG and check Pulse.
- [ ] Save and verify this updated guide externally or publish it with separate approval.
- [ ] Immediately before deletion, run `git status -sb --ignored` and `git ls-remote origin refs/heads/main`. Preserve any new local work and confirm the audited commit remains available.
- [ ] Keep Structural_RAG and shared images intact. Recheck ownership before any separate cleanup decision.

## 24. Final deletion readiness verdict

**CONDITIONALLY SAFE TO DELETE** for fresh synthetic operation. Preserve this guide first. The clean data pipeline passed. Cold builds and the full scheduled web stack remain unverified.

| Component | Status | Location | Recovery | Verification | Safe to discard |
|---|---|---|---|---|---|
| Code, test and project documents | Synced | GitHub main | Section 9 | Cloned | Yes |
| Updated guide | Local change | Current checkout | Section 20 | External copy pending | After copying |
| PostgreSQL and Airflow | Generated state sufficient | GitHub SQL, DAG and Compose | Sections 11–13 | Fresh migration and DAG passed | Yes for demo |
| Kafka | Historical gap accepted for demo | GitHub producer and simulator | New broker and topic | Ingestion passed | Yes for demo |
| Logs, caches and optional key | Excluded | Template and provider | Regenerate | AI disabled successfully | Yes |
| Local images | Rebuild instructions available | Registries and GitHub | Section 10 | Cached images tested | Retain if needed by other containers |
| Shared Postgres and Structural_RAG | In use | Docker Desktop | Leave intact | Status checked | No |

