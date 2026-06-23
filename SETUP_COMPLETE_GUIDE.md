# PulseGrid — Complete Setup Guide (WSL2 Ubuntu + Databricks + Confluent Cloud)

This is your end-to-end setup guide for running PulseGrid with:
- **Local orchestration**: Docker Airflow + PostgreSQL in WSL2 Ubuntu
- **Cloud streaming**: Databricks + Confluent Cloud Kafka
- **Continuous jobs**: Sensor simulator and Bronze ingestion running 24/7 on Databricks
- **Hourly batches**: Silver, Gold, and PostgreSQL export triggered by Airflow

---

## Table of Contents

1. [Prerequisites & WSL2 Ubuntu Environment](#prerequisites--wsl2-ubuntu-environment)
2. [PostgreSQL Setup (Local in WSL2)](#postgresql-setup-local-in-wsl2)
3. [Confluent Cloud Kafka Setup](#confluent-cloud-kafka-setup)
4. [Databricks Workspace Setup](#databricks-workspace-setup)
5. [Databricks Secrets Configuration](#databricks-secrets-configuration)
6. [Docker Airflow Stack (Local)](#docker-airflow-stack-local)
7. [Databricks Jobs Configuration](#databricks-jobs-configuration)
8. [Airflow DAG Configuration](#airflow-dag-configuration)
9. [Network Connectivity: Databricks → Local PostgreSQL](#network-connectivity-databricks--local-postgresql)
10. [Testing & Verification](#testing--verification)
11. [Troubleshooting](#troubleshooting)

---

## Prerequisites & WSL2 Ubuntu Environment

### Minimum Requirements
- **Windows 10/11** with WSL2 enabled
- **Ubuntu 20.04+** (or any distro) running in WSL2
- **Docker Desktop for Windows** with WSL2 backend enabled
- **Databricks workspace** (free or paid, with workspace URL)
- **Confluent Cloud account** (free tier is sufficient)
- **Python 3.10+** in WSL2

### 1.1 Verify WSL2 and Ubuntu

```bash
# In Windows PowerShell (elevated)
wsl --list --verbose
# Should show Ubuntu with VERSION 2

# Or in WSL2 Ubuntu shell
wsl.exe -l -v
```

### 1.2 Install Docker Desktop WSL2 Backend

1. Download **Docker Desktop for Windows**
2. During install, enable **"Use the WSL 2 based engine"**
3. Ensure Docker daemon is running: `docker --version` (should show v20+)

### 1.3 Verify Python in WSL2 Ubuntu

```bash
# In WSL2 Ubuntu terminal
python3 --version          # Should be 3.10+
pip3 --version
python3 -m venv --help     # Verify venv support
```

If Python isn't installed:
```bash
sudo apt update
sudo apt install -y python3.11 python3.11-venv python3-pip
```

### 1.4 Install Databricks CLI (in WSL2)

```bash
pip3 install databricks-cli
databricks --version
```

### 1.5 Install ngrok (for PostgreSQL tunnel)

Download from https://ngrok.com/download and add to WSL2 PATH, or:
```bash
curl -s https://ngrok-agent.s3.amazonaws.com/ngrok-v3-stable-linux-amd64.zip -o ngrok.zip
unzip ngrok.zip
sudo mv ngrok /usr/local/bin/
ngrok --version
```

---

## PostgreSQL Setup (Local in WSL2)

### 2.1 Install PostgreSQL Server in WSL2

```bash
# In WSL2 Ubuntu
sudo apt update
sudo apt install -y postgresql postgresql-contrib

# Start the PostgreSQL service
sudo service postgresql start

# Verify it's running
sudo service postgresql status
```

### 2.2 Create the PulseGrid Database and Schema

```bash
# Connect as the postgres system user
sudo -u postgres psql

# Then in the psql prompt:
CREATE USER pulsegrid WITH PASSWORD 'pulsegrid';
CREATE DATABASE pulsegrid OWNER pulsegrid;

# Exit psql
\q
```

### 2.3 Apply the Schema

```bash
# From your WSL2 terminal (in the pulsegrid project directory)
sudo -u postgres psql -d pulsegrid -f docker/init-pulsegrid-db.sql
```

Verify the schema was created:
```bash
sudo -u postgres psql -d pulsegrid -c "
  \dt
  SELECT table_name FROM information_schema.tables 
    WHERE table_schema='public';
"
```

You should see `motor_health_summary` and `export_audit_log` tables.

### 2.4 Configure PostgreSQL for Remote Connections

For Databricks to connect via ngrok tunnel, allow localhost connections:

Edit `/etc/postgresql/14/main/postgresql.conf` (version may vary):
```bash
sudo nano /etc/postgresql/14/main/postgresql.conf
```

Find and uncomment/set:
```
listen_addresses = 'localhost'  # default, listens on 127.0.0.1
```

Also edit `/etc/postgresql/14/main/pg_hba.conf`:
```bash
sudo nano /etc/postgresql/14/main/pg_hba.conf
```

Ensure these lines exist:
```
# IPv4 local connections:
host    all         all         127.0.0.1/32            md5
host    all         all         ::1/128                 md5
```

Restart PostgreSQL:
```bash
sudo service postgresql restart
```

### 2.5 Test Local PostgreSQL Connection

```bash
# Direct connection (no password since we set 'pulsegrid')
psql -U pulsegrid -d pulsegrid -h localhost -c "SELECT COUNT(*) FROM motor_health_summary;"
# Should return: count
#       0
```

**Save these credentials for later:**
- Host: `localhost`
- Port: `5432`
- Database: `pulsegrid`
- User: `pulsegrid`
- Password: `pulsegrid`

---

## Confluent Cloud Kafka Setup

### 3.1 Create Confluent Cloud Cluster

1. Go to **https://confluent.cloud**
2. Sign up or log in (free tier is fine)
3. **Create a cluster**:
   - Type: **Basic** (or Standard if you want better durability)
   - Region: Pick any region (e.g. `us-east-1` on AWS)
   - Provider: AWS (or your preference)
4. Click **Create cluster** and wait ~5 minutes

### 3.2 Create Topic

1. In your cluster, go to **Topics** → **Create topic**
2. Topic name: `sensors.intelliamp`
3. Partitions: `6` (allows Spark to parallelize consumption)
4. Replication factor: **Auto** (default)
5. **Create topic**

### 3.3 Generate API Credentials

1. In your cluster, go to **API Keys** → **Create key**
2. Scope: **Granular access** (or Cluster scope for simplicity)
3. Copy the **Key** (API Key) and **Secret** — save them now, you won't see the secret again

**Save these credentials:**
- API Key: `your-api-key-here`
- API Secret: `your-api-secret-here`

### 3.4 Get Bootstrap Server Address

1. In your cluster, go to **Cluster overview** → **Cluster settings** → **Endpoints**
2. Copy the **Bootstrap server** (looks like `pkc-xxxxx.us-east-1.aws.confluent.cloud:9092`)

**Save this:**
- Bootstrap server: `pkc-xxxxx.us-east-1.aws.confluent.cloud:9092`

---

## Databricks Workspace Setup

### 4.1 Create Databricks Workspace (if needed)

If you don't have one:
1. Go to **https://databricks.com** → **Free trial** (or use a paid account)
2. Choose your region, create account
3. Wait for workspace to initialize
4. Save your **Workspace URL** (looks like `https://adb-1234567890.cloud.databricks.com`)

### 4.2 Get Your Workspace URL and Region

Your workspace URL is shown in the browser address bar:
```
https://adb-1234567890.us-west-2.cloud.databricks.com/
           ^^^^^^^^^^^            ^^^^^^^^^^
           workspace ID           region
```

**Save your workspace URL (full, including https://)**

### 4.3 Generate Personal Access Token

1. In Databricks, click your **User icon** (top right) → **Settings**
2. Go to **Developer** → **Access tokens** → **Generate new token**
3. Set **Lifetime** to something reasonable (e.g., 90 days)
4. **Generate** and copy the token immediately

**Save this token securely — you'll use it in two places:**
1. Airflow connection (to trigger jobs)
2. Databricks CLI (to upload notebooks and set secrets)

---

## Databricks Secrets Configuration

### 5.1 Upload Notebooks to Databricks

First, set up the Databricks CLI to use your workspace:

```bash
# In WSL2 Ubuntu terminal
databricks configure --host https://adb-1234567890.us-west-2.cloud.databricks.com --token your-token-here

# Verify configuration
databricks workspace list /
```

### 5.2 Create PulseGrid Secrets Scope

```bash
databricks secrets create-scope --scope pulsegrid
```

### 5.3 Store Kafka Credentials

```bash
# Bootstrap servers
databricks secrets put --scope pulsegrid --key kafka-bootstrap-servers
# Paste your value: pkc-xxxxx.us-east-1.aws.confluent.cloud:9092
# Press Ctrl+D (or Cmd+D on Mac) to submit

# API Key
databricks secrets put --scope pulsegrid --key kafka-api-key
# Paste your Confluent API Key

# API Secret
databricks secrets put --scope pulsegrid --key kafka-api-secret
# Paste your Confluent API Secret
```

### 5.4 Store PostgreSQL Credentials

**For now, use local values. You'll update these after setting up the ngrok tunnel.**

```bash
databricks secrets put --scope pulsegrid --key postgres-host
# Paste: localhost

databricks secrets put --scope pulsegrid --key postgres-port
# Paste: 5432

databricks secrets put --scope pulsegrid --key postgres-database
# Paste: pulsegrid

databricks secrets put --scope pulsegrid --key postgres-user
# Paste: pulsegrid

databricks secrets put --scope pulsegrid --key postgres-password
# Paste: pulsegrid
```

### 5.5 Verify Secrets Were Created

```bash
databricks secrets list-scopes
databricks secrets list --scope pulsegrid
```

---

## Docker Airflow Stack (Local)

### 6.1 Prerequisites in WSL2

Ensure Docker Desktop is running and WSL2 integration is enabled. Test:
```bash
docker --version
docker ps  # Should work without sudo
```

If you get permission issues, add your user to docker group:
```bash
sudo usermod -aG docker $USER
# Log out and back in
```

### 6.2 Copy Project to WSL2 (if needed)

If your project is on Windows C:\ drive, it's accessible in WSL2:
```bash
cd /mnt/c/Users/PC/Downloads/pulsegrid/pulsegrid
# Or mount it in your WSL home for better performance:
cp -r /mnt/c/Users/PC/Downloads/pulsegrid/pulsegrid ~/pulsegrid
cd ~/pulsegrid
```

### 6.3 Generate Airflow Fernet Key

Airflow needs a secret key for encryption:

```bash
python3 << 'EOF'
from cryptography.fernet import Fernet
key = Fernet.generate_key().decode()
print(key)
EOF
```

Save this key — you'll use it next.

### 6.4 Update docker-compose.yml

Edit `docker-compose.yml` and update the Fernet key:

```yaml
x-airflow-common: &airflow-common
  image: apache/airflow:2.9.1-python3.11
  environment: &airflow-common-env
    AIRFLOW__CORE__EXECUTOR: LocalExecutor
    AIRFLOW__DATABASE__SQL_ALCHEMY_CONN: postgresql+psycopg2://airflow:airflow@postgres:5432/airflow
    AIRFLOW__CORE__FERNET_KEY: "your-generated-key-here"  # ← Replace this
    AIRFLOW__CORE__LOAD_EXAMPLES: "false"
    AIRFLOW__API__AUTH_BACKENDS: "airflow.api.auth.backend.basic_auth"
    _PIP_ADDITIONAL_REQUIREMENTS: "apache-airflow-providers-databricks==6.8.0"
```

### 6.5 Start Docker Airflow

```bash
cd ~/pulsegrid
docker compose up -d
```

Monitor startup:
```bash
docker compose logs -f
# Wait until you see "Scheduler and webserver started" and no error messages
```

### 6.6 Access Airflow UI

Open **http://localhost:8080** in your browser:
- Username: `admin`
- Password: `admin`

You should see the Airflow home page with a list of DAGs.

### 6.7 Verify PostgreSQL Container

```bash
docker exec pulsegrid_postgres psql -U airflow -d airflow -c "SELECT 1;"
# Should return: ?column?
#        1
```

---

## Databricks Jobs Configuration

Databricks Jobs are *not* triggered by Airflow — they run continuously or on a schedule independent of Airflow. Set them up manually in the Databricks UI.

### 7.1 Create Cluster for Continuous Jobs

1. In Databricks, go to **Compute** → **Create Cluster**
2. **Cluster name**: `pulsegrid-continuous`
3. **Cluster mode**: Single node (sufficient for the sensor simulator and Bronze ingestion)
4. **Node type**: `i3.xlarge` or similar (1 worker node)
5. **Databricks runtime**: `15.3 LTS` (or latest Spark 3.5)
6. **Advanced options**:
   - Auto-terminate after: `30 minutes idle` (saves cost if you stop the jobs)
7. **Create cluster** and wait for it to start

### 7.2 Create Continuous Job: Sensor Simulator

1. Go to **Workflows** → **Jobs** → **Create Job**
2. **Job name**: `pulsegrid-sensor-simulator`
3. **Task** → **Notebook**: 
   - Workspace path: `/Workspace/01_sensor_simulator` (upload the notebook first, see below)
   - Cluster: Select `pulsegrid-continuous`
4. **Trigger**: **Continuous** (found in the Job trigger settings)
   - This tells Databricks to keep the job running, restarting it if it fails
5. **Save & Run** → **Run now**

**Note:** If you haven't uploaded notebooks yet, see section 7.4 below.

### 7.3 Create Continuous Job: Bronze Ingestion

1. Go to **Workflows** → **Jobs** → **Create Job**
2. **Job name**: `pulsegrid-bronze-ingestion`
3. **Task** → **Notebook**: `/Workspace/02_bronze_ingestion`
4. **Cluster**: Select `pulsegrid-continuous`
5. **Trigger**: **Continuous**
6. **Save & Run** → **Run now**

**Record these Job IDs** — you'll need them for Airflow:
- Sensor Simulator Job ID: (look in the URL or job details)
- Bronze Ingestion Job ID: (look in the URL or job details)

### 7.4 Upload Notebooks to Databricks

```bash
# In WSL2 terminal, in your pulsegrid directory
# Upload all notebooks to Databricks workspace

for notebook in notebooks/*.py; do
  name=$(basename "$notebook" .py)
  databricks workspace import "$notebook" "/Workspace/$name" --language PYTHON --overwrite
done

# Verify they're uploaded
databricks workspace list /Workspace
```

### 7.5 Create Batch Jobs: Silver, Gold, Export (Triggered by Airflow)

These three jobs are triggered by Airflow on an hourly schedule, so they have a different setup:

1. **Job name**: `pulsegrid-silver-transform`
   - Task → Notebook: `/Workspace/03_silver_transformation`
   - **Trigger**: *None* (Airflow will trigger this via the API)
   - **Record the Job ID** (visible in URL or job details page)

2. **Job name**: `pulsegrid-gold-aggregates`
   - Task → Notebook: `/Workspace/04_gold_aggregates`
   - **Trigger**: *None*
   - **Record the Job ID**

3. **Job name**: `pulsegrid-rdbms-export`
   - Task → Notebook: `/Workspace/05_rdbms_export`
   - **Trigger**: *None*
   - **Record the Job ID**

**Save these three Job IDs — critical for Airflow configuration.**

---

## Airflow DAG Configuration

### 8.1 Add Databricks Connection in Airflow

Open **http://localhost:8080**:

1. Go to **Admin** → **Connections** → **+** (plus button)
2. Fill in:
   - **Connection Id**: `databricks_default`
   - **Connection Type**: `Databricks`
   - **Host**: `https://adb-1234567890.us-west-2.cloud.databricks.com` (your workspace URL)
   - **Password**: (paste your Personal Access Token)
   - Leave other fields blank
3. **Save**

Or via CLI:
```bash
docker exec -it $(docker ps -q -f "label=com.docker.compose.service=airflow-webserver") \
  airflow connections add 'databricks_default' \
  --conn-type 'databricks' \
  --conn-host 'https://adb-1234567890.us-west-2.cloud.databricks.com' \
  --conn-password 'your-personal-access-token'
```

### 8.2 Update DAG Job IDs

Edit `airflow/dags/databricks_iot_orchestration.py` and update:

```python
SILVER_JOB_ID = "101"   # Replace with your actual Job ID from section 7.5
GOLD_JOB_ID   = "102"   # Replace with your actual Job ID
EXPORT_JOB_ID = "103"   # Replace with your actual Job ID
```

### 8.3 Verify DAG is Loaded

In Airflow UI, you should see `pulsegrid_iot_orchestration` in the DAG list. 
If not, check:

```bash
docker compose logs airflow-scheduler | grep pulsegrid
```

### 8.4 Test DAG Manually

In Airflow UI:
1. Click the DAG name: `pulsegrid_iot_orchestration`
2. Click **Trigger DAG** (play button)
3. Watch the Graph view as tasks run sequentially
4. Check Databricks UI → **Workflows** → **Job Runs** to confirm jobs executed

---

## Network Connectivity: Databricks → Local PostgreSQL

Your local PostgreSQL in WSL2 is not directly reachable from Databricks (it's on your private network). You need a tunnel.

### 9.1 Set Up ngrok Tunnel for PostgreSQL

```bash
# In a separate WSL2 terminal window
ngrok tcp 5432

# Output will look like:
# Forwarding   tcp://0.tcp.ngrok.io:18223 -> localhost:5432
```

**Save the ngrok address and port:**
- Host: `0.tcp.ngrok.io` (or whatever ngrok shows)
- Port: `18223` (will be different each time)

### 9.2 Update Databricks Secrets with ngrok Address

```bash
databricks secrets put --scope pulsegrid --key postgres-host
# Paste: 0.tcp.ngrok.io

databricks secrets put --scope pulsegrid --key postgres-port
# Paste: 18223
```

### 9.3 Test Connectivity from Databricks

In any Databricks notebook, run this cell:

```python
from pyspark.sql import SparkSession

pg_host = dbutils.secrets.get(scope="pulsegrid", key="postgres-host")
pg_port = dbutils.secrets.get(scope="pulsegrid", key="postgres-port")
pg_database = dbutils.secrets.get(scope="pulsegrid", key="postgres-database")
pg_user = dbutils.secrets.get(scope="pulsegrid", key="postgres-user")
pg_password = dbutils.secrets.get(scope="pulsegrid", key="postgres-password")

url = f"jdbc:postgresql://{pg_host}:{pg_port}/{pg_database}"

test_df = (
    spark.read.format("jdbc")
    .option("url", url)
    .option("dbtable", "motor_health_summary")
    .option("user", pg_user)
    .option("password", pg_password)
    .option("driver", "org.postgresql.Driver")
    .load()
)

display(test_df.limit(5))
```

Expected output: Empty table (no data yet) or successful connection message.

If you get an error, see **Troubleshooting** below.

---

## Testing & Verification

### 10.1 Start Everything

**Terminal 1 — PostgreSQL (WSL2):**
```bash
sudo service postgresql start
sudo service postgresql status  # Should be "online"
```

**Terminal 2 — ngrok tunnel (WSL2):**
```bash
ngrok tcp 5432
# Leave running and note the forwarding address
```

**Terminal 3 — Docker Airflow + Postgres (WSL2):**
```bash
cd ~/pulsegrid
docker compose up -d
docker compose logs -f  # Watch startup
```

### 10.2 Verify Airflow UI

Navigate to **http://localhost:8080**:
- Databricks connection should exist (Admin → Connections → databricks_default)
- `pulsegrid_iot_orchestration` DAG should be visible

### 10.3 Run a Manual DAG Trigger

1. Click the DAG
2. Click **Trigger DAG** (play button)
3. In the **Graph** tab, watch tasks execute

Expected:
- Silver job starts and completes
- Gold job starts and completes
- Export job starts and completes

### 10.4 Check Continuous Jobs in Databricks

In **Workflows** → **Job Runs**:
- `pulsegrid-sensor-simulator` should be running or in a "failed, auto-restarting" state
- `pulsegrid-bronze-ingestion` should be running or in a "failed, auto-restarting" state

Click into each to see live metrics (input rate, processing rate, batch duration).

### 10.5 Verify Data Flow

In any Databricks notebook, check what data has arrived:

```python
# Check Bronze table
display(spark.sql("SELECT COUNT(*) FROM bronze_sensors"))

# Check Silver table  
display(spark.sql("SELECT COUNT(*) FROM silver_sensors"))

# Check Gold table
display(spark.sql("SELECT COUNT(*) FROM gold_motor_health"))
```

Check PostgreSQL locally:

```bash
# In WSL2 terminal
psql -U pulsegrid -d pulsegrid -h localhost -c "
  SELECT COUNT(*) FROM motor_health_summary;
"
```

---

## Troubleshooting

### Issue: Databricks notebooks fail with "Secret scope not found"

**Cause:** Secrets weren't created in the right scope.

**Fix:**
```bash
databricks secrets list-scopes
# Should show: pulsegrid

databricks secrets list --scope pulsegrid
# Should show: kafka-bootstrap-servers, kafka-api-key, etc.
```

If missing, re-run section 5 (Databricks Secrets Configuration).

---

### Issue: PostgreSQL connection from Databricks times out

**Cause:** ngrok tunnel not running or incorrect host/port.

**Fix:**
1. Ensure ngrok is running: `ngrok tcp 5432` in a WSL2 terminal
2. Check the forwarding address (changes each time ngrok restarts)
3. Update secrets: `databricks secrets put --scope pulsegrid --key postgres-host` (and postgres-port)
4. Test connectivity in a Databricks notebook (section 9.3)

---

### Issue: Airflow DAG doesn't trigger Databricks jobs

**Cause:** Databricks connection not configured or Job IDs are wrong.

**Fix:**
1. Verify connection exists: Airflow UI → Admin → Connections → databricks_default
2. Check Job IDs in `airflow/dags/databricks_iot_orchestration.py`
3. Look at Airflow task logs (in the UI, click a task run, then **Log**)

---

### Issue: Docker containers exit immediately

**Cause:** Port conflict or missing Fernet key.

**Fix:**
```bash
docker compose down
docker compose logs  # See error messages
# Fix docker-compose.yml (Fernet key, ports)
docker compose up -d
```

---

### Issue: Continuous jobs fail with "Task failed and auto-restart is enabled"

**Cause:** Usually a code error in the notebook or missing secret.

**Fix:**
1. Check the job run logs in Databricks UI (Workflows → Job Runs → Click job → Logs)
2. Common issue: `dbutils.secrets.get()` fails because the secret name is misspelled
3. Re-verify all secrets exist: `databricks secrets list --scope pulsegrid`

---

## Summary Checklist

Complete these in order:

- [ ] **WSL2 + Ubuntu** installed and verified
- [ ] **PostgreSQL** installed locally, schema created, accessible
- [ ] **Confluent Cloud** cluster and topic created, credentials saved
- [ ] **Databricks** workspace accessible, Personal Access Token generated
- [ ] **Databricks Secrets** created (kafka-*, postgres-*)
- [ ] **Notebooks** uploaded to Databricks workspace
- [ ] **Continuous jobs** created (Sensor Simulator, Bronze Ingestion)
- [ ] **Batch jobs** created (Silver, Gold, Export) with Job IDs recorded
- [ ] **Docker Airflow** stack running (`docker compose up -d`)
- [ ] **Databricks connection** added to Airflow
- [ ] **Airflow DAG** updated with correct Job IDs
- [ ] **ngrok tunnel** running for PostgreSQL (`ngrok tcp 5432`)
- [ ] **PostgreSQL secrets** updated with ngrok host/port
- [ ] **Test run** completed: Manual DAG trigger → all tasks succeed
- [ ] **Data flow verified**: Check Bronze/Silver/Gold counts, PostgreSQL has exports

Once all checkboxes are complete, your PulseGrid system is live and streaming!

---

## Next Steps

1. **Monitor in production**: Watch Airflow logs and Databricks job metrics daily
2. **Iterate on notebooks**: Edit notebooks in Databricks, restart continuous jobs
3. **Scale as needed**: Increase cluster size if input rate > processing rate
4. **Add alerting**: Configure Airflow email notifications or Slack alerts on DAG failure

---

## Architecture Recap

```
Sensor Simulator (Databricks, continuous)
     ↓ JSON records
Kafka (Confluent Cloud, always-on)
     ↓ spark.readStream.format("kafka")
Bronze Ingestion (Databricks, continuous)
     ↓ checkpointed Delta Lake
Bronze Table (delta_lake/bronze_sensors)
     ↓ triggered hourly by Airflow
Silver Transformation (Databricks batch)
     ↓ dedup + anomaly flagging
Silver Table (delta_lake/silver_sensors)
     ↓ triggered hourly by Airflow
Gold Aggregates (Databricks batch)
     ↓ 5-min windows
Gold Table (delta_lake/gold_motor_health)
     ↓ triggered hourly by Airflow
PostgreSQL Export (Databricks batch)
     ↓ JDBC upsert
PostgreSQL (local, WSL2)
     ↓
BI tools / dashboards
```

Good luck! Questions? Refer back to the individual config files in `config/` directory for deeper dives into each component.
