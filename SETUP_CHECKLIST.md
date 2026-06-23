# PulseGrid Setup — Quick Reference Checklist

Print this and check off each step as you complete it.

## Phase 1: Local Infrastructure (WSL2 Ubuntu)

### WSL2 & Environment
- [ ] WSL2 enabled and Ubuntu installed
- [ ] Docker Desktop running with WSL2 backend
- [ ] Python 3.10+ installed in WSL2: `python3 --version`
- [ ] Databricks CLI installed: `databricks --version`
- [ ] ngrok installed: `ngrok --version`

### PostgreSQL Setup (WSL2)
- [ ] PostgreSQL installed: `sudo apt install postgresql`
- [ ] PostgreSQL service running: `sudo service postgresql start`
- [ ] User and database created:
  ```bash
  sudo -u postgres psql
  CREATE USER pulsegrid WITH PASSWORD 'pulsegrid';
  CREATE DATABASE pulsegrid OWNER pulsegrid;
  \q
  ```
- [ ] Schema imported: `sudo -u postgres psql -d pulsegrid -f docker/init-pulsegrid-db.sql`
- [ ] Local test passed: `psql -U pulsegrid -d pulsegrid -h localhost -c "SELECT 1;"`

**Saved Postgres Credentials:**
- Host: `localhost`
- Port: `5432`
- Database: `pulsegrid`
- User: `pulsegrid`
- Password: `pulsegrid`

---

## Phase 2: Cloud Services

### Confluent Cloud Kafka
- [ ] Confluent Cloud account created
- [ ] Cluster created (Basic tier, any region)
- [ ] Topic `sensors.intelliamp` created with 6 partitions
- [ ] API key and secret generated

**Saved Kafka Credentials:**
- Bootstrap servers: `_______________________`
- API Key: `_______________________`
- API Secret: `_______________________`

### Databricks Workspace
- [ ] Databricks workspace accessible
- [ ] Personal Access Token generated

**Saved Databricks Credentials:**
- Workspace URL: `https://adb-_________.cloud.databricks.com`
- Personal Access Token: `_______________________`

---

## Phase 3: Databricks Configuration

### Secrets Setup
- [ ] Databricks CLI configured: `databricks configure --host ... --token ...`
- [ ] Secrets scope created: `databricks secrets create-scope --scope pulsegrid`
- [ ] Kafka secrets stored:
  - [ ] `kafka-bootstrap-servers`
  - [ ] `kafka-api-key`
  - [ ] `kafka-api-secret`
- [ ] PostgreSQL secrets stored (initial values):
  - [ ] `postgres-host` = `localhost`
  - [ ] `postgres-port` = `5432`
  - [ ] `postgres-database` = `pulsegrid`
  - [ ] `postgres-user` = `pulsegrid`
  - [ ] `postgres-password` = `pulsegrid`
- [ ] Verify secrets: `databricks secrets list --scope pulsegrid`

### Notebooks Upload
- [ ] Notebooks uploaded to Databricks workspace:
  ```bash
  for notebook in notebooks/*.py; do
    name=$(basename "$notebook" .py)
    databricks workspace import "$notebook" "/Workspace/$name" --language PYTHON --overwrite
  done
  ```
- [ ] Verify upload: `databricks workspace list /Workspace`

### Continuous Jobs (Sensor Simulator & Bronze Ingestion)
- [ ] Cluster created: `pulsegrid-continuous` (single-node)
- [ ] Job created: `pulsegrid-sensor-simulator`
  - Notebook: `/Workspace/01_sensor_simulator`
  - Trigger: **Continuous**
  - Job ID: `_______________________`
- [ ] Job created: `pulsegrid-bronze-ingestion`
  - Notebook: `/Workspace/02_bronze_ingestion`
  - Trigger: **Continuous**
  - Job ID: `_______________________`

### Batch Jobs (Triggered by Airflow)
- [ ] Job created: `pulsegrid-silver-transform`
  - Notebook: `/Workspace/03_silver_transformation`
  - Trigger: **None** (Airflow will trigger)
  - Job ID: `_______________________`
- [ ] Job created: `pulsegrid-gold-aggregates`
  - Notebook: `/Workspace/04_gold_aggregates`
  - Trigger: **None**
  - Job ID: `_______________________`
- [ ] Job created: `pulsegrid-rdbms-export`
  - Notebook: `/Workspace/05_rdbms_export`
  - Trigger: **None**
  - Job ID: `_______________________`

---

## Phase 4: Docker Airflow Stack

### Docker Setup
- [ ] Fernet key generated:
  ```python
  python3 << 'EOF'
  from cryptography.fernet import Fernet
  key = Fernet.generate_key().decode()
  print(key)
  EOF
  ```
  - Fernet Key: `_______________________`
- [ ] `docker-compose.yml` updated with Fernet key
- [ ] Docker stack running: `docker compose up -d`
- [ ] All containers healthy: `docker compose ps`
- [ ] Airflow UI accessible: http://localhost:8080 (admin / admin)
- [ ] PostgreSQL container test: `docker exec pulsegrid_postgres psql -U airflow -d airflow -c "SELECT 1;"`

### Airflow Configuration
- [ ] Databricks connection created:
  - Connection ID: `databricks_default`
  - Type: `Databricks`
  - Host: `https://adb-_________.cloud.databricks.com`
  - Password: `<personal-access-token>`
- [ ] DAG uploaded: `airflow/dags/databricks_iot_orchestration.py`
- [ ] DAG updated with Job IDs:
  ```python
  SILVER_JOB_ID = "101"   # ← Update these
  GOLD_JOB_ID   = "102"
  EXPORT_JOB_ID = "103"
  ```
- [ ] DAG visible in Airflow UI
- [ ] DAG triggers successfully (manual test)

---

## Phase 5: Network Tunnel

### ngrok Setup
- [ ] ngrok running in separate terminal: `ngrok tcp 5432`
- [ ] Forwarding address noted: `tcp://0.tcp.ngrok.io:_____`
- [ ] Databricks secrets updated:
  - [ ] `postgres-host` = `0.tcp.ngrok.io`
  - [ ] `postgres-port` = `<ngrok-port>`
- [ ] Connectivity test from Databricks notebook passed (Section 9.3 in full guide)

---

## Phase 6: End-to-End Testing

### Verification Steps
- [ ] PostgreSQL running locally: `sudo service postgresql status`
- [ ] Docker Airflow stack running: `docker compose ps`
- [ ] ngrok tunnel running: `ngrok tcp 5432` (separate terminal)
- [ ] Continuous jobs running in Databricks:
  - Sensor Simulator: Check Workflows → Job Runs
  - Bronze Ingestion: Check Workflows → Job Runs
- [ ] Manual DAG trigger successful:
  - Airflow UI → Click DAG → Trigger DAG
  - Watch Graph view as tasks execute
  - All tasks should reach green "success" state
- [ ] Data flowing:
  - Bronze table has data: `spark.sql("SELECT COUNT(*) FROM bronze_sensors")`
  - Silver table has data: `spark.sql("SELECT COUNT(*) FROM silver_sensors")`
  - Gold table has data: `spark.sql("SELECT COUNT(*) FROM gold_motor_health")`
  - PostgreSQL has exports: `psql -U pulsegrid -d pulsegrid -h localhost -c "SELECT COUNT(*) FROM motor_health_summary;"`

---

## Notes & Troubleshooting

### If something breaks...

**PostgreSQL connection fails from Databricks:**
- Check ngrok is running: `ngrok tcp 5432`
- Check credentials are updated: `databricks secrets list --scope pulsegrid`
- Test in notebook: Use code in Section 9.3 of full guide

**Airflow DAG fails to trigger jobs:**
- Check connection exists: Airflow UI → Admin → Connections
- Check Job IDs in DAG match Databricks
- Check Airflow logs: `docker compose logs airflow-scheduler`

**Continuous jobs failing:**
- Check job logs in Databricks UI (Workflows → Job Runs)
- Common issue: Secret name mispelled
- Restart job: Databricks UI → Job Runs → Stop → Run again

**Docker won't start:**
- Check Fernet key is set in docker-compose.yml
- Check ports aren't in use: `docker ps`
- See full logs: `docker compose logs`

---

## Next Steps (After Setup Complete)

1. **Monitor continuously**: Check Databricks job metrics daily
2. **Set up alerting**: Configure Airflow email or Slack notifications
3. **Iterate and develop**: Edit notebooks, restart continuous jobs
4. **Scale as needed**: Increase cluster size if lagging behind input rate
5. **Export real data**: Replace the `rate` source with real sensor data

---

Good luck! Refer to `SETUP_COMPLETE_GUIDE.md` for detailed instructions on any step.
