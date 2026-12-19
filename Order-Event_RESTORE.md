# Order-Event restoration guide | Commerce Pulse

Windows 11 · PowerShell · audit dated 2026-12-18

**NOT SAFE TO DELETE.** Preserve the original stopped containers and volume. Even recreating Kafka can lose the only observed copy of its history. Copy this document outside the checkout. Sections 8 and 20 apply to the old machine. Sections 9–17 apply to a fresh, isolated machine.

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
Local main tracks origin/main. Local HEAD, live remote HEAD, remote main and independent clone all resolved to `2cd1ade9a0161794bbb5d1e3b3807dfe437ea3e0`. Remote default main. No other advertised branches or tags. One local branch, zero ahead or behind, no stash, submodules or LFS objects found.

## 4. GitHub completeness audit

All 24 committed files cloned, including the application, DAG, SQL, README, three Dockerfiles and requirements lists, Compose, .env.example, .gitignore, root and Pulse .dockerignore. No tracked edits to existing files. Before this report the following additions were absent remotely.

| Path | State and proposal |
|---|---|
| test_fraud_metrics.py | Staged, 256 lines. Candidate for a reviewed commit adding the standalone 21-case test |
| RESUME_METRICS.txt | Staged, 75 lines. Preserve privately |
| VERIFIED_METRICS.md | Staged, 143 lines. Preserve privately |
| New_App_Intake_Sheet.md | Untracked. Preserve privately |
| Order-Event_RESTORE.md | New private audit document. Copy out separately |

Do not commit the whole index. No approval to publish or edit existing files was assumed. Proposed future changes requiring review include README.md (create .env first, use PowerShell SQL commands and warn about broker loss), docker-compose.yml (persist /tmp/kafka-logs after a tested migration, parameterize Airflow credentials and restrict listeners). The README quick start omits the mandatory env file. Its Unix redirects and line continuations do not work as written in PowerShell. Its volume reset destroys history.

No transitive locks, hash pins, CI deployment, standalone migration framework or tracked test runner found. Image tags can move. Root .dockerignore does not cover child build contexts. Producer and consumer copy selected files, Pulse copies its context. Keep secrets outside those folders. No required absolute Windows source paths found. Old Docker bindings are path-specific.

## 5. Software prerequisites

Use Windows 11 x64 with virtualization enabled, administrative access for installation, WSL 2, Docker Desktop in Linux container mode, modern Compose v2 or newer, Git, Windows tar and **PowerShell 7.4+** for byte-preserving native redirects. Audit Compose was 5.1.4. Use an isolated trusted machine with inbound access blocked because the demo publishes ports on all interfaces and includes fixed development credentials. Allow disk space for several GB of images plus builds, data and backup copies.

## 6. Required environment variables

Copy .env.example to .env in the root. The ignored local file differed only on GEMINI_API_KEY, which was populated. Never print rendered Compose configuration or share environment dumps. Use a private password manager for the original setting or obtain a replacement through the authorized Google AI Studio account. Keep it empty during recovery.

| Names | Function and example defaults |
|---|---|
| KAFKA_BOOTSTRAP, KAFKA_TOPIC | kafka:9092 and order-events inside Compose |
| EVENTS_PER_SECOND, MALFORMED_RATE, DUPLICATE_RATE | 5, 0.10, 0.10 |
| POSTGRES_HOST, POSTGRES_PORT, POSTGRES_DB, POSTGRES_USER | postgres, 5432, orders_db, postgres |
| POSTGRES_PASSWORD | Cluster initialization and app access. Use the matching private configuration for historical data |
| POSTGRES_HOST_PORT, PULSE_HOST_PORT | Host 5440 and 8090 |
| AIRFLOW_UID | Container UID 50000 |
| _AIRFLOW_WWW_USER_USERNAME, _AIRFLOW_WWW_USER_PASSWORD | Initial UI account. Retrieve from private configuration. Existing metadata keeps existing accounts |
| GEMINI_API_KEY, GEMINI_MODEL | Optional AI access and model alias gemini-flash-lite-latest |

Optional app overrides CONSUMER_GROUP and PULSE_GROUP select offset groups. AI_ROW_CAP and AI_STATEMENT_TIMEOUT_MS default to 500 and 4000. ETL_BATCH_LIMIT defaults to 5000 in the DAG and would need injecting into Airflow's shared environment. Airflow does not consume the app env_file. Compose fixes AIRFLOW__DATABASE__SQL_ALCHEMY_CONN, warehouse credentials, AIRFLOW__WEBSERVER__SECRET_KEY, LocalExecutor, examples off, DAGs unpaused and config exposure on. Changing only the DB password in .env breaks alignment. Coordinate any hardening separately before network exposure. Avoid shell overrides.

## 7. External service dependencies

GitHub access, Docker Hub and PyPI for clean builds. Optional POST /api/ask contacts generativelanguage.googleapis.com over HTTPS for Gemini generateContent. Confirm authorization, quota and model availability separately before sending questions or data. No external database required.

## 8. Data and model backup inventory

| Class | Items |
|---|---|
| 1. GitHub | Runtime source, dashboard, schema, SQL analytics, DAG and configuration template |
| 2. Downloadable | Container bases and Python packages subject to registry availability |
| 3. Reproducible | Built services, empty schema, new random orders and derived results, network and blank volumes |
| 4. Separate backup | Four local files, this guide, private .env, PostgreSQL including Airflow, Kafka history and offsets, historical logs if wanted |
| 5. Disposable | Python bytecode, regenerated process state, empty broker mounts after rechecking, generated Airflow runtime files after reviewing for customization |

All eight observed containers were exited. Kafka and Postgres exited 255, so assume crash recovery may be necessary. No clean shutdown or data integrity inferred. Docker labels point at **C:\Users\Kalp Shah\Desktop\Order-Event**, one level above the nested checkout. Only the nested folder was visible there. Previous binds for postgres/init.sql and airflow/dags and airflow/logs no longer resolve there. Confirm this is the intended historical stack and locate any older moved bind contents before deletion. Do not run Compose up on the old machine.

**Old machine backup procedure, not executed.** User input required for an encrypted external drive. Use a new directory, keep a second private copy, and do not sync secrets to GitHub. Run from the original project root in PowerShell 7.4+. Keep all services stopped throughout. Abort on any error. Never reuse a partial backup folder.

```powershell
$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $true
if ($PSVersionTable.PSVersion -lt [version]'7.4') { throw 'Use PowerShell 7.4+' }
$drive = Read-Host 'Full path of encrypted external archive root'
$B = Join-Path (Resolve-Path $drive).Path ('Order-Event-' + (Get-Date -Format yyyyMMdd-HHmmss))
New-Item -ItemType Directory -Path $B | Out-Null
$names = 'kafka','postgres','producer','consumer','pulse','airflow-init','airflow-scheduler','airflow-webserver'
foreach ($n in $names) {
  $c = docker inspect $n | ConvertFrom-Json
  if ($c.State.Status -ne 'exited' -or $c.Config.Labels.'com.docker.compose.project' -ne 'order-event') { throw "Check $n" }
}
if (docker ps -q --filter volume=order-event_pgdata) { throw 'Database volume in use' }
docker volume inspect order-event_pgdata --format '{{.Name}}'
$files = 'test_fraud_metrics.py','RESUME_METRICS.txt','VERIFIED_METRICS.md','New_App_Intake_Sheet.md','Order-Event_RESTORE.md','.env'
foreach ($f in $files) {
  Copy-Item -LiteralPath $f -Destination $B
  if ((Get-FileHash $f).Hash -ne (Get-FileHash (Join-Path $B $f)).Hash) { throw $f }
}
tar -cf "$B\logs.tar" airflow/logs
git bundle create "$B\main.bundle" main
git bundle verify "$B\main.bundle"
docker cp -a kafka:/tmp/kafka-logs - > "$B\kafka.tar"
docker run --rm --network none --read-only --mount type=volume,src=order-event_pgdata,dst=/source,readonly,volume-nocopy --entrypoint tar postgres:16 -C /source -cf - . > "$B\pg.tar"
$k = tar -tf "$B\kafka.tar"
$p = tar -tf "$B\pg.tar"
foreach ($pattern in 'kafka-logs/meta.properties','__cluster_metadata-0/','order-events-0/','__consumer_offsets-') {
  if (!($k -match $pattern)) { throw "Missing $pattern" }
}
foreach ($pattern in 'PG_VERSION','global/pg_control','base/','pg_wal/') {
  if (!($p -match $pattern)) { throw "Missing $pattern" }
}
tar -tf "$B\logs.tar" | Measure-Object
$B
```

The temporary tar helper has read-only access to the existing PG volume. Kafka's three anonymous mounts reported 0 B. The actual records, KRaft metadata and consumer offsets were visible under **/tmp/kafka-logs in the container layer**. Back up both systems at the same stopped point. A project ZIP misses them. If any anonymous mount now has data, suspend cleanup and archive it as described below.

Optional insurance for unpinned builds, before hashing, on the old machine with enough space. Keep images private. Confirm current tags still match the audited containers first.

```powershell
docker image save -o "$B\images.tar" order-event-pulse:latest order-event-consumer:latest order-event-producer:latest apache/kafka:3.7.0 apache/airflow:2.9.3-python3.11 postgres:16
```

Create the manifest once, then verify on both machines. Keep a trusted copy of its printed digest separately.

```powershell
if (Test-Path "$B\manifest.csv") { throw 'Existing manifest' }
Get-ChildItem -Force -File $B | ForEach-Object {
  [pscustomobject]@{Name=$_.Name; SHA256=(Get-FileHash $_.FullName).Hash}
} | Export-Csv "$B\manifest.csv" -NoTypeInformation -NoClobber
Get-FileHash "$B\manifest.csv"
```

On either machine set $B to the dated directory and compare the manifest digest against the trusted record before using any files.

```powershell
$B = (Resolve-Path (Read-Host 'Full dated backup directory')).Path
Get-FileHash "$B\manifest.csv"
Import-Csv "$B\manifest.csv" | ForEach-Object {
  if ((Get-FileHash (Join-Path $B $_.Name) -ErrorAction Stop).Hash -ne $_.SHA256) { throw $_.Name }
}
```

Hashes verify transfer only. Require the isolated recovery checks below as well.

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
git switch --detach 2cd1ade9a0161794bbb5d1e3b3807dfe437ea3e0
git fsck --full
Copy-Item .env.example .env
New-Item -ItemType Directory -Force airflow/logs | Out-Null
$env:COMPOSE_PROJECT_NAME = 'order-event'
docker compose config --quiet
docker compose config --services
```

Expect linux and eight services. Authenticate through Git Credential Manager if needed. Offline source fallback after section 8 verification is `git clone -b main "$B\main.bundle" Order-Event` from the empty parent, then the same checkout. Keep the template for initial tests with AI disabled. See section 20 for private files. No virtual environment required.

## 10. Docker restoration guide

Use the project root in the same shell throughout. Check for conflicts even if another project name was used. Fixed container names override Compose isolation.

```powershell
docker ps -a --format '{{.Names}}'
docker volume ls
docker network ls
Get-NetTCPConnection -State Listen | Where-Object LocalPort -In 5440,8080,8090,9092
```

Stop here on any name, volume, network or port conflict. On the new host choose **one** image path.

* Rebuild for a new demo or if no image backup exists.

```powershell
docker compose pull postgres kafka airflow-init airflow-webserver airflow-scheduler
docker pull python:3.11-slim
docker compose build --pull --no-cache producer consumer pulse
```

* For historical recovery prefer `docker image load -i "$B\images.tar"` from a verified backup. Skip pulls and builds in this case. Inspect with `docker image ls --digests`. Audited app ID prefixes were 2cd6efd7685a (Pulse), 6b587eaa6748 (producer), 0cb02b6d0958 (consumer). For original base versions if tags moved, use these commands on a fresh host before container creation.

```powershell
$images = @{
 'postgres:16'='postgres@sha256:be01cf82fc7dbba824acf0a82e150b4b360f3ff93c6631d7844af431e841a95c'
 'apache/kafka:3.7.0'='apache/kafka@sha256:41c20d65b0a2180b9deca056d47540771752e69fe9225d5748dd65a25a9675d7'
 'apache/airflow:2.9.3-python3.11'='apache/airflow@sha256:cc5fcb91e93e4dfe4fd8b1b53a9155dfa2670fb829891a9658a0f36ac55f67ef'
}
foreach ($tag in $images.Keys) {
  docker pull $images[$tag]
  docker tag $images[$tag] $tag
}
```

Create containers without starting them. Compose creates order-event_default, order-event_pgdata and Kafka anonymous volumes. Postgres mounts ./postgres/init.sql read-only into /docker-entrypoint-initdb.d/init.sql and pgdata at /var/lib/postgresql/data. Airflow mounts ./airflow/dags and ./airflow/logs at the corresponding /opt/airflow paths.

```powershell
if ((docker volume ls -q) -contains 'order-event_pgdata') { throw 'Expected fresh host' }
docker compose create --no-build --pull never
docker compose ps -a
```

**New demo** skips all archive extraction and proceeds to section 13. **Historical recovery** first verify section 8 hashes. Restore Kafka into the fresh, never-started container before section 11. The native input redirect below passes tar bytes intact and preserves archive ownership. Do not extract through NTFS.

```powershell
if ((docker inspect kafka --format '{{.State.Status}}') -ne 'created') { throw 'Expected new Kafka' }
Push-Location $B
try {
  cmd.exe /d /c "docker cp -a - kafka:/tmp < kafka.tar"
  if ($LASTEXITCODE) { throw 'Kafka extraction failed' }
} finally { Pop-Location }
docker diff kafka | Select-String '/tmp/kafka-logs/meta.properties'
```

Require the expected path. Preserve the original KRaft cluster ID, node ID, topic and broker version in Compose. Never format over restored data. The original anonymous volumes were as follows.

| Mount | Old volume ID |
|---|---|
| /var/lib/kafka/data | cdfebf2cdd0b46da29b0a9d79a7ac97e730eecf6448670fe7ebcc2959d44e8c7 |
| /etc/kafka/secrets | 6d4b50a69bac25c85f581eef318d5bc0c6e67398c22ac21165eb5ce6bde998b3 |
| /mnt/shared/config | 9d7fdcbf321eef89afb48f5f32031708142e68fd1595c546b2a79359169f6c17 |

If mounts changed, run this function with Backup on the stopped original before hashing and Restore on the newly created replacement only. Map by destination. Check tar listings and compare file contents before accepting.

```powershell
function Copy-BrokerMounts([ValidateSet('Backup','Restore')]$Mode) {
  $broker = docker inspect kafka | ConvertFrom-Json
  $expected = if ($Mode -eq 'Backup') {'exited'} else {'created'}
  if ($broker.State.Status -ne $expected) { throw 'Unexpected state' }
  foreach ($m in $broker.Mounts) {
    if ($m.Type -ne 'volume') { throw 'Review changed mount type' }
    $file = 'mount' + $m.Destination.Replace('/','-') + '.tar'
    $v = "type=volume,src=$($m.Name),dst=/v,volume-nocopy"
    if ($Mode -eq 'Backup') {
      if (Test-Path "$B\$file") { throw 'Archive exists' }
      docker run --rm --network none --mount "$v,readonly" --entrypoint tar postgres:16 -C /v -cf - . > "$B\$file"
      tar -tf "$B\$file" | Measure-Object
    } else {
      docker run --rm --network none --mount $v --mount "type=bind,src=$B,dst=/backup,readonly" --entrypoint sh postgres:16 -ec 'test -z "$(ls -A /v)" && tar -xpf "/backup/$1" -C /v' sh $file
    }
  }
}
```

## 11. Database restoration guide

Empty start runs postgres/init.sql once, creating airflow plus raw_order_events, orders, etl_run_log and indexes in orders_db. Airflow init runs `airflow db migrate` and creates the UI account. Its shell tolerates user creation errors, so check logs and login. No separate warehouse migration chain exists.

Historical path only, after Kafka extraction, restore the **entire** cold Linux PG16 cluster including users, WAL and both databases into the empty new volume. Use matching architecture, image and credentials. Do not run init.sql manually or import into an initialized cluster.

```powershell
if ((docker inspect postgres --format '{{.State.Status}}') -ne 'created') { throw 'Expected new Postgres' }
docker run --rm --network none --user 0 --mount type=volume,src=order-event_pgdata,dst=/restore,volume-nocopy --mount "type=bind,src=$B,dst=/backup,readonly" --entrypoint sh postgres:16 -ec 'test -z "$(ls -A /restore)" && tar -xpf /backup/pg.tar -C /restore && test "$(cat /restore/PG_VERSION)" = 16'
```

If extraction fails, keep the originals and investigate on a new empty target. The old cluster may need WAL recovery. Do not clear WAL. A stale PID error warrants checking the isolated copy and confirming no live server uses it before specialist repair. No logical dump was observed.

## 12. Model and dataset restoration

No local weights, checkpoints, embeddings, vector DB, Redis, SQLite, uploaded media, curated training data or model downloads were found. Fraud scoring uses in-memory rules and rolling statistics. These reset on restart. Faker generates new orders, including malformed and duplicate traffic. Historical results require section 11, the broker archive and any private evaluation files. Gemini is external.

## 13. Application execution commands

For either path after the preceding steps, use start to preserve the created Kafka container.

```powershell
docker compose start postgres kafka
docker compose ps -a
docker compose logs --tail 60 postgres kafka
docker inspect postgres kafka --format '{{.Name}} {{.State.Health.Status}}'
```

Wait for both healthy. Postgres checks pg_isready every 5s and Kafka lists topics every 10s, both with 12 retries. **Before restarting writers**, check historical data on the recovery copy.

```powershell
docker compose exec -T postgres psql -U postgres -d orders_db -c 'SELECT count(*),max(kafka_offset) FROM raw_order_events GROUP BY kafka_topic,kafka_partition; SELECT count(*) FROM orders; SELECT count(*) FROM etl_run_log;'
docker compose exec -T postgres psql -U postgres -d airflow -c '\dt'
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list
```

For historical recovery also run the following. Require order-events, expected offset ranges, Airflow tables and plausible historical counts. Keep a private record. Resolve any mismatch before continuing. Fresh installs can have empty tables and no topic yet.

```powershell
docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group landing-loader
docker compose exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic order-events
```

Run init then remaining services. Confirm init exited 0 and migration succeeded before the second block.

```powershell
docker compose start airflow-init
docker wait airflow-init
docker compose logs --tail 60 airflow-init
```

```powershell
docker compose start airflow-webserver airflow-scheduler producer consumer pulse
docker compose ps -a
docker compose logs --tail 50 producer consumer pulse airflow-scheduler
```

## 14. Testing and verification

On a disposable restoration copy after startup, expect seven running services plus completed init. Review logs locally for errors without sharing secrets.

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

Expect populated orders and ETL history. Optional private test after section 20 restoration, using the running Pulse container without installing Python on Windows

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

**Future old-host cleanup only, after verified recovery and explicit deletion decision. Never run during audit.** Original paths moved. Use exact original IDs and labels, with services already stopped. Never run this on the recovered host. Confirm the section 10 mount IDs and zero sizes again using `docker system df -v`. Unidentified dangling volumes are excluded. No other container was observed using the project network or four mounts. postgres:16 is shared with another project and must remain.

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

Confirm the network is order-event_default and the volume label is order-event. The next step destroys the Kafka writable layer and attached anonymous volumes. Removing pgdata separately destroys both databases.

```powershell
docker container rm -v $old
docker network rm order-event_default
docker volume rm order-event_pgdata
docker image rm order-event-pulse:latest order-event-consumer:latest order-event-producer:latest
```

Optional only after confirming no other project depends on either image, including stopped containers and other Compose configurations

```powershell
docker ps -a --filter ancestor=apache/kafka:3.7.0
docker ps -a --filter ancestor=apache/airflow:2.9.3-python3.11
```

If both lists are empty and tags still refer to the audited images, `docker image rm apache/kafka:3.7.0 apache/airflow:2.9.3-python3.11`. Leave shared layers, other volumes, networks and global build cache alone.

## 19. Local files safe to delete

Bytecode and __pycache__ are regenerable. Source was recoverable at audit time. Keep the complete folder until section 23 passes. No local venv found. The checkout before this guide totaled 3,620,266 logical bytes including 3,358,358 bytes under airflow/logs. No reparse points observed. Allocation and hard-link savings were not measured.

Approximate Docker logical savings after verified removal are 360 MB PG, 457 MB container layers including 185 MB Kafka, and 190 MB unique app image layers, about 1.0 GB combined. Optional unshared Kafka and Airflow image layers add about 2.62 GB. Shared Python layers may add some space if no longer referenced. Excludes shared Postgres, unspecified caches and unrelated volumes. Docker Desktop virtual disk space may stay allocated on Windows. Separate temporary audit clone and environments measured about 180 MB logical outside this project and were left intact.

## 20. Files and data that must be preserved

Keep the section 8 archive, manifest digest, private configuration, any missing older bind content and this document off the machine. Treat logs, data, images and generated configuration as private. Airflow writable layers showed runtime files including airflow.cfg and webserver_config.py. If customized, preserve before hashing using `docker cp airflow-webserver:/opt/airflow/webserver_config.py "$B\webserver_config.py"` and the following for each configuration.

```powershell
foreach ($n in 'airflow-init','airflow-scheduler','airflow-webserver') {
  docker cp "$($n):/opt/airflow/airflow.cfg" "$B\$n.cfg"
}
```

After verifying hashes on the new machine, retain these optional copies privately for comparison with regenerated files. If customized settings are confirmed, reconcile them before startup. User input is needed for unknown customizations. Do not overwrite new generated settings blindly.

Restore private additions to a new clone only after review. Keep personal documents outside Git. Restore historical logs to a separate empty folder for inspection, away from active logging.

```powershell
$private = Join-Path $HOME 'Order-Event-Private'
New-Item -ItemType Directory $private -ErrorAction Stop | Out-Null
foreach ($f in 'RESUME_METRICS.txt','VERIFIED_METRICS.md','New_App_Intake_Sheet.md','Order-Event_RESTORE.md') {
  Copy-Item "$B\$f" $private
}
tar -xf "$B\logs.tar" -C $private
if (Test-Path test_fraud_metrics.py) { throw 'Review existing test' }
Copy-Item "$B\test_fraud_metrics.py" .
Get-ChildItem "$private\airflow\logs" -Recurse -File | Measure-Object
```

Expect 106 log-tree files at audit time. For exact private configuration instead of the template, before section 9's Copy-Item step and only after authorization to enable AI, run `Copy-Item "$B\.env" .env` in the clean checkout and skip the template copy. Verify with `if ((Get-FileHash .env).Hash -ne (Get-FileHash "$B\.env").Hash) { throw 'Configuration mismatch' }`. Keep .env ignored and never paste values into reports. A replacement key requires secure local editing. Recreate only affected app services when applying environment changes, never the broker.

## 21. Restoration verification results

| Scope | Evidence |
|---|---|
| Executed against GitHub | Live refs queried, clean temporary clone, matching SHA, git fsck, 24 files, template copied, Compose config --quiet passed |
| Independent Python checks | Remote source compiled on Windows Python 3.12.6. Uncached binary installs and pip check passed but producer import failed on kafka.vendor.six.moves. Fresh managed 3.11.16 environment installed all three lists and passed uv pip check for 43 packages with a metadata normalization warning. Producer, consumer, Pulse and routes imported. FastAPI TestClient GET / returned HTTP 200 and 18177 bytes without startup hooks. Empty payload scored malformed |
| Original checkout only | Compose validation passed. Local test script passed 21/21 on Python 3.12.6. Script absent from GitHub |
| Read-only Docker inspection | Inventory, stopped states, mounts, labels, networks, size estimates, image digests and selected filesystem differences. No data consistency test |
| Inspected only | SQL, DAG, Dockerfiles, health checks, dependency ordering, startup and restore commands |
| Not executed | Docker pulls/builds, running services, migrations, API health with live DB, broker delivery, ETL, backup creation or extraction, restart, Gemini calls and cleanup |

Initial sandbox GitHub and Docker access failed. Authorized read-only retries succeeded. An initial Docker label quoting error was corrected. Sandbox Git warned about global ignore permissions and rejected a later status query in the differently owned temporary clone. Original status was independently checked outside the sandbox. No Git trust settings changed. Temporary audit directory was %TEMP%\oe-audit-00dfc048-4d97-45b0-911d-2dc79f0f5ec0. Do not depend on it for restoration.

## 22. Outstanding blockers and unresolved issues

No external backup was supplied or verified. User input needed for encrypted destination, original stack identity, historical data acceptance, any older bind directories and optional AI access. Stopped database health and broker consistency remain unknown. No guarantee of future registry availability. Startup was intentionally avoided given fixed names, stale binds and existing state. Do not infer end-to-end success from an import or static response.

## 23. Final archival checklist

- [ ] Confirm ownership and reconcile the parent-folder bindings and any customized configuration.
- [ ] Copy this guide, all local additions, private environment and logs outside the checkout. Verify key recovery privately.
- [ ] Archive the stopped PG cluster and Kafka layer together. Review anonymous mounts and preserve changed contents. Consider saving images and keep the Git bundle.
- [ ] Verify archive contents, manifest hashes and a second independent copy.
- [ ] Restore to a fresh isolated machine. Compare DB counts, DAG history, broker metadata and offsets before writers start.
- [ ] Pass startup, dashboard, test suite, ingestion, DAG, analytics and restart checks. Record results externally.
- [ ] Recheck Git changes and Docker ownership immediately before any removal. Refresh backups if anything changed.
- [ ] Keep shared resources. Authorize deletion separately only after all required checks pass.

## 24. Final deletion readiness verdict

**NOT SAFE TO DELETE** as of this audit.

| Component | Current status | Backup or remote location | Restoration method | Verification | Safe to delete now |
|---|---|---|---|---|---|
| Committed source | Synced | GitHub main | Clone pinned SHA | Clone passed | Source alone yes |
| Test and three documents | Local only | External archive pending | Section 20 | Local test only | No |
| Private .env | Ignored | Vault or encrypted copy pending | Sections 6, 20 | Recovery untested | No |
| PostgreSQL and Airflow history | Stopped | order-event_pgdata only observed | pg.tar | Size only | No |
| Kafka history | Stopped | kafka writable layer | kafka.tar | Paths only | No |
| Airflow logs and old binds | Moved paths | Local logs, archive pending | logs.tar and reconcile | Partial | No |
| App images and runtime | Rebuildable in principle | Docker Hub, PyPI, optional images.tar | Build or load | Imports only | Wait |
| Anonymous mounts | Empty at audit | Three Kafka volumes | Recreate | 0 B reported | After recheck |
| Python bytecode | Generated | None needed | Regenerate | Inspected | Yes |
| Shared Postgres image | Other dependent | Docker Desktop | Leave intact | Sharing confirmed | No |
| This guide | Local | External copy pending | Copy file | Created | No |

