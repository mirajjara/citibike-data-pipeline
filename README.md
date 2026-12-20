# Citi Bike Data Pipeline

Airflow schedules a Databricks serverless notebook that polls [Citi Bike GBFS](https://gbfs.lyft.com/gbfs/2.3/bkn/gbfs.json) and inserts station snapshots into `workspace.default.citibike_station_status_history`. The feed is live. Use `retrieved_ts` for the actual observation time and `scheduled_ts` for the intended run. A late observation cannot reconstruct an earlier state.

## 1. Prepare each Databricks workspace

1. In Workspace, import `citibike_api_exploration.ipynb` from this branch into your own workspace folder. After notebook edits, re-import the updated file at the same path, or pull the correct branch in a Databricks Git folder. Check the job task's source and path before testing. Changes on your PC do not sync automatically.
2. Jobs & Pipelines → Create job. Name it `citibike_station_status_ingestion`. Add a notebook task named `ingest_station_status`, source Workspace, selecting that notebook and serverless compute. Set task retries to zero, one concurrent job run, and no schedule or trigger. Airflow owns scheduling and retries.
3. Add a job parameter named `scheduled_ts` with an empty default. Run now with different parameters and supply the current UTC timestamp, e.g. generate it in PowerShell with `[DateTimeOffset]::UtcNow.ToString("o")`. Missing or timezone-naive input deliberately fails. Confirm the printed scheduled and retrieval times are separate and run [validation.sql](validation.sql) to verify the first write. Copy the numeric **job** ID, not a run or folder ID.
4. Settings → Developer → Access tokens. If permitted, create a short-lived workspace token with the Jobs scope. Keep it in a password manager. Test the job lookup from PowerShell with local Python. Replace the host with your own HTTPS workspace origin only.

```powershell
$env:DBX_HOST = 'https://YOUR-WORKSPACE-HOST'
$env:DATABRICKS_JOB_ID = 'YOUR_NUMERIC_JOB_ID'
python -c "import os,getpass,urllib.request as u; url=os.environ['DBX_HOST']+'/api/2.2/jobs/get?job_id='+str(int(os.environ['DATABRICKS_JOB_ID'])); req=u.Request(url,headers={'Authorization':'Bearer '+getpass.getpass('Workspace token: ').strip()}); print(u.urlopen(req,timeout=20).status)"
```

Require HTTP 200. If authentication or the Jobs API is unavailable, stop and report the error on #1 without credentials. A 401 suggests a missing, expired or incorrect token, a 403 suggests permissions, and a missing job suggests a workspace/ID mismatch. A lookup alone does not prove permission to run.

## 2. Start local Airflow

Use Docker Desktop with Linux containers or Docker Engine and Compose v2. Run from the repo root. This development stack uses Airflow 3.4.1 standalone, SQLite and a persistent Docker volume. The Databricks provider is pinned to 7.26.0. If switching from another scheduler, pause that DAG first and avoid port conflicts. This is a separate metadata store. Recreate the connection here.

```powershell
Copy-Item .env.example .env -ErrorAction Stop
docker compose version
docker build -t citibike-local-init .
$key = docker run --rm --entrypoint python citibike-local-init -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
if ($LASTEXITCODE -ne 0 -or -not $key) { throw 'Key generation failed' }
(Get-Content .env) -replace '^FERNET_KEY=$', "FERNET_KEY=$key" | Set-Content .env -Encoding ascii
```

Do this only for a fresh install. Edit `.env` to set the same numeric job ID as above. Shell variables override Compose defaults. Keep the key stable and private. Never commit .env, tokens, rendered Compose configuration or unredacted logs.

```powershell
docker compose config --quiet
docker compose up -d --build
docker compose logs airflow | Select-String 'Password for user'
docker compose exec airflow airflow dags list-import-errors
docker compose exec airflow airflow dags list | Select-String citibike
```

Wait for startup. Open http://localhost:8080 (or AIRFLOW_UI_PORT) with admin and the locally generated password. Under Admin → Connections create a Databricks connection matching DATABRICKS_CONN_ID (default `databricks_default`). Host = your workspace HTTPS origin, Login empty, Password = raw token, Extra empty. Renew the token before expiry. No host or token is required in source code.

## 3. Run and monitor

Unpause the DAG in the UI, trigger once manually and open the task log to find the Databricks run. Confirm the task stays active until the remote job finishes. A manual run without a logical date uses its DAG run start, stable across task retries. Scheduled runs use the UTC cron instant. The task polls every 30 seconds, times out after 12 minutes per attempt and retries twice at two-minute intervals. Check remote status before rerunning after timeouts.

```powershell
docker compose exec airflow airflow dags list-runs citibike_station_status_ingestion --limit 12 --output json
```

Keep Docker and the PC awake. Verify four successive scheduled successes 15 minutes apart plus one manual success. Compare each to [validation.sql](validation.sql). Inspect the task log and Databricks run output for failures. If timestamps match unexpectedly, confirm the executed notebook version and run parameters. No catchup or historical backfill. Keep late retrievals identifiable and report gaps. Stop with `docker compose down` without deleting volumes.

Free Edition previously allowed a token-authenticated Jobs API lookup (200) and successful job execution. Those observations predate this pinned build. Sustained capacity is unverified. Measure scheduled successes, failures, gaps and quota messages for a full UTC day (96 expected at 15 minutes). If throttled, record the first failure and reset time, report it on #1, then temporarily set `CITIBIKE_SCHEDULE="0 * * * *"` in .env and run `docker compose up -d --force-recreate` pending discussion. Do not fill missing intervals with current GBFS data.

## 4. Verify failure handling and replay

Use a separate test job with the same parameters and zero retries, plus a copy of the notebook. Keep its schedule off. Pause the original Airflow DAG and wait for active runs to finish. Point DATABRICKS_JOB_ID in .env at the test job, update or unset any shell override, and recreate the container. Confirm the new ID in the parsed DAG before unpausing.

* **Failure test:** put `raise RuntimeError("intentional retry check")` first in the test notebook, before any network access or writes. Trigger one manual DAG run away from a schedule boundary. Capture three failed Databricks attempts for the same DAG run, two up-for-retry transitions separated by at least two minutes between failure and next attempt, and the final failed state. Record times, the stable scheduled_ts parameter and sanitized error. Pause after the test and remove the exception.
* **Replay:** in the test copy only, change table_name to a fresh scratch Delta table. Run that job twice in Databricks with the same explicit current ISO timestamp, copying the first parameter exactly. Run validation.sql against the scratch name after each run. Expect one snapshot and zero duplicate keys. Check MERGE metrics in table history. For identical station sets the second insert count must be zero. The live feed can change between calls. New station IDs can add new keys, and existing keys retain the first observation. Also run the full duplicate query against live history.
* Restore the real job ID, recreate the container, verify the original job and resume the DAG. Post sanitized run states and query results on #1. Never paste tokens or workspace credentials.
