# PulseGrid — Command Reference & Quick Start

Fast command reference for common operations during setup and maintenance.

---

## WSL2 Ubuntu Commands

### PostgreSQL Operations
```bash
# Start PostgreSQL service
sudo service postgresql start

# Check PostgreSQL status
sudo service postgresql status

# Connect to PostgreSQL as pulsegrid user
psql -U pulsegrid -d pulsegrid -h localhost

# Quick query (no interactive prompt)
psql -U pulsegrid -d pulsegrid -h localhost -c "SELECT COUNT(*) FROM motor_health_summary;"

# Import schema from file
sudo -u postgres psql -d pulsegrid -f docker/init-pulsegrid-db.sql

# Stop PostgreSQL
sudo service postgresql stop

# View PostgreSQL logs
sudo tail -f /var/log/postgresql/postgresql-*.log
```

### Docker Commands
```bash
# Start the Airflow + Postgres stack
docker compose up -d

# Stop the stack
docker compose down

# View logs
docker compose logs -f

# Logs from a specific service
docker compose logs -f airflow-webserver
docker compose logs -f postgres

# Execute command in running container
docker exec pulsegrid_postgres psql -U airflow -d airflow -c "SELECT 1;"

# Stop and remove volumes (careful — removes data!)
docker compose down -v

# Rebuild images (if docker-compose.yml changed)
docker compose build --no-cache
```

### ngrok Tunnel
```bash
# Start ngrok tunnel for PostgreSQL
ngrok tcp 5432

# In separate terminal, capture the forwarding address
# Example output: Forwarding   tcp://0.tcp.ngrok.io:12345 -> localhost:5432
```

### Databricks CLI
```bash
# Configure CLI (one-time)
databricks configure --host https://adb-xxxxx.cloud.databricks.com --token <your-token>

# List workspace contents
databricks workspace list /Workspace

# Upload a notebook
databricks workspace import notebooks/01_sensor_simulator.py /Workspace/01_sensor_simulator --language PYTHON --overwrite

# Upload all notebooks at once
for notebook in notebooks/*.py; do
  name=$(basename "$notebook" .py)
  databricks workspace import "$notebook" "/Workspace/$name" --language PYTHON --overwrite
done

# Create secrets scope
databricks secrets create-scope --scope pulsegrid

# List all scopes
databricks secrets list-scopes

# Store a secret
databricks secrets put --scope pulsegrid --key kafka-bootstrap-servers
# (paste value and press Ctrl+D)

# List all secrets in a scope
databricks secrets list --scope pulsegrid

# View a secret (if you have permission)
databricks secrets get --scope pulsegrid --key kafka-bootstrap-servers
```

---

## Airflow Commands

### Access Airflow in Docker
```bash
# Execute command inside the Airflow webserver container
docker exec -it <container-name> airflow <command>

# Find container name
docker ps | grep airflow

# Example: List all DAGs
docker exec pulsegrid_airflow_webserver airflow dags list

# Trigger a DAG manually
docker exec pulsegrid_airflow_webserver airflow dags trigger pulsegrid_iot_orchestration

# View DAG definition
docker exec pulsegrid_airflow_webserver airflow dags show pulsegrid_iot_orchestration

# Check if DAG has errors
docker exec pulsegrid_airflow_webserver airflow dags list-import-errors
```

### Via Airflow Web UI (http://localhost:8080)
```
1. Admin → Connections → + → Add Databricks connection
2. Admin → Variables → + → Add variables if needed
3. DAGs → Click your DAG → Trigger DAG (play button)
4. Monitor Graph or Calendar view
5. Click failed task → Log → View error details
```

---

## Databricks Notebook Operations

### In a Databricks Notebook
```python
# Retrieve secrets
kafka_bootstrap = dbutils.secrets.get(scope="pulsegrid", key="kafka-bootstrap-servers")
pg_host = dbutils.secrets.get(scope="pulsegrid", key="postgres-host")

# Display dataframe
display(df)

# Quick SQL query
display(spark.sql("SELECT COUNT(*) FROM bronze_sensors"))

# Save checkpoint location
spark.conf.set("spark.sql.streaming.checkpointLocation", "/Workspace/_checkpoints/bronze_ingestion")

# Read from Delta table
df = spark.read.format("delta").table("bronze_sensors")

# Test PostgreSQL connection
from pyspark.sql import SparkSession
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

### Databricks UI Operations
```
1. Workflows → Jobs → Create Job
2. Name: pulsegrid-<job-name>
3. Task → Notebook → Select notebook from workspace
4. Cluster → Select cluster (or create new)
5. Trigger → Set to "Continuous" or "None"
6. Save & Run
```

---

## Verification Commands

### Verify Setup Is Complete
```bash
# 1. PostgreSQL running and accessible
psql -U pulsegrid -d pulsegrid -h localhost -c "SELECT 1;"
# Expected: 1

# 2. Docker Airflow stack running
docker ps | grep airflow
docker ps | grep postgres
# Expected: 2 containers

# 3. Databricks CLI configured
databricks workspace list /Workspace
# Expected: List of notebooks

# 4. Secrets configured
databricks secrets list --scope pulsegrid
# Expected: List of secrets (kafka-*, postgres-*)

# 5. Notebooks uploaded
databricks workspace list /Workspace
# Expected: 01_sensor_simulator, 02_bronze_ingestion, etc.

# 6. Airflow connection exists
docker exec pulsegrid_airflow_webserver airflow connections list | grep databricks
# Expected: databricks_default | Databricks | ...

# 7. Airflow DAG loads without error
docker exec pulsegrid_airflow_webserver airflow dags show pulsegrid_iot_orchestration
# Expected: DAG structure (no Python errors)

# 8. ngrok tunnel running
# Check in separate terminal where you ran: ngrok tcp 5432
# Expected: "Forwarding   tcp://0.tcp.ngrok.io:PORT -> localhost:5432"
```

---

## Monitoring Commands

### Monitor Airflow
```bash
# Live logs
docker compose logs -f airflow-scheduler
docker compose logs -f airflow-webserver

# DAG run history
docker exec pulsegrid_airflow_webserver airflow dags list-runs --dag-id pulsegrid_iot_orchestration

# Check if DAG has any import errors
docker exec pulsegrid_airflow_webserver airflow dags list-import-errors
```

### Monitor Databricks
```bash
# List jobs
databricks jobs list

# List job runs (most recent first)
databricks runs list

# Get details on a specific job
databricks jobs get --job-id 123

# View job run output
databricks runs get-output --run-id 456
```

### Monitor PostgreSQL
```bash
# Check table sizes
psql -U pulsegrid -d pulsegrid -h localhost -c "
  SELECT 
    schemaname,
    tablename,
    pg_size_pretty(pg_total_relation_size(schemaname||'.'||tablename)) AS size
  FROM pg_tables
  WHERE schemaname = 'public'
  ORDER BY pg_total_relation_size(schemaname||'.'||tablename) DESC;
"

# Check row counts
psql -U pulsegrid -d pulsegrid -h localhost -c "
  SELECT 
    'motor_health_summary' AS table_name,
    COUNT(*) AS row_count
  FROM motor_health_summary
  UNION ALL
  SELECT 'export_audit_log', COUNT(*) FROM export_audit_log;
"

# View live query activity
psql -U pulsegrid -d pulsegrid -h localhost -c "
  SELECT pid, usename, application_name, state, query_start, query 
  FROM pg_stat_activity 
  WHERE state != 'idle';
"
```

---

## Troubleshooting Commands

### If Databricks secrets not working
```bash
# List scope again
databricks secrets list-scopes

# If scope doesn't exist, create it
databricks secrets create-scope --scope pulsegrid

# Store secrets again
databricks secrets put --scope pulsegrid --key kafka-bootstrap-servers
# paste: pkc-xxxxx.us-east-1.aws.confluent.cloud:9092
# Press Ctrl+D
```

### If PostgreSQL connection fails
```bash
# Check service is running
sudo service postgresql status

# Check it's listening on localhost
sudo netstat -tlnp | grep postgres

# View recent errors
sudo tail -20 /var/log/postgresql/postgresql-*.log

# Try connecting with verbose output
psql -U pulsegrid -d pulsegrid -h localhost -v ON_ERROR_STOP=on
```

### If Docker containers fail
```bash
# Check logs
docker compose logs

# Stop and clean
docker compose down
docker system prune -a  # WARNING: removes all unused images/containers

# Rebuild
docker compose build --no-cache

# Start again
docker compose up -d
```

### If Airflow DAG doesn't load
```bash
# Check syntax
python3 airflow/dags/databricks_iot_orchestration.py

# Check import errors
docker exec pulsegrid_airflow_webserver airflow dags list-import-errors

# View DAG file in container
docker exec pulsegrid_airflow_webserver cat /opt/airflow/dags/databricks_iot_orchestration.py | head -50
```

### If ngrok tunnel drops
```bash
# Restart ngrok
ngrok tcp 5432

# Update Databricks secrets with new address
databricks secrets put --scope pulsegrid --key postgres-host
# paste new address from ngrok output

databricks secrets put --scope pulsegrid --key postgres-port
# paste new port from ngrok output

# Test connection in notebook
# Use code from Section 9.3 in SETUP_COMPLETE_GUIDE.md
```

---

## Stopping Everything

When you're done working:

```bash
# Stop Docker stack
docker compose down

# Stop PostgreSQL
sudo service postgresql stop

# Stop ngrok
# Ctrl+C in the terminal where ngrok is running
```

---

## Quick Summary

**Every Day (in this order):**
1. Start PostgreSQL: `sudo service postgresql start`
2. Start Docker: `cd ~/pulsegrid && docker compose up -d`
3. Start ngrok: `ngrok tcp 5432` (separate terminal)
4. Check Airflow UI: http://localhost:8080
5. Check Databricks continuous jobs: Workflows → Job Runs

**If errors occur:** Check relevant section in SETUP_COMPLETE_GUIDE.md or Troubleshooting section above.

**When done:** `docker compose down`, `sudo service postgresql stop`, Ctrl+C ngrok.

---

Good luck! You're all set!
