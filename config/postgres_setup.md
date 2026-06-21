# Connecting Databricks to PostgreSQL — Network Setup

`05_rdbms_export.py` runs on a Databricks cluster and needs to reach your
PostgreSQL instance over JDBC. This is straightforward if Postgres is
cloud-hosted, but requires an extra step if you're running the local Docker
Postgres from `docker-compose.yml` on your own laptop.

---

## Option A — Cloud-hosted Postgres (recommended, simplest)

Use any managed Postgres: Supabase (free tier), Neon (free tier), AWS RDS,
Azure Database for PostgreSQL, or Railway. All are directly reachable from a
Databricks cluster over the public internet (with proper credentials and,
ideally, IP allowlisting).

1. Create a Postgres instance and note: host, port, database, user, password
2. Run `docker/init-pulsegrid-db.sql` against it manually (or via your
   provider's SQL console) to create the `motor_health_summary` and
   `export_audit_log` tables
3. Store credentials in Databricks Secrets:

```bash
databricks secrets put --scope pulsegrid --key postgres-host
databricks secrets put --scope pulsegrid --key postgres-port      # usually 5432
databricks secrets put --scope pulsegrid --key postgres-database  # "pulsegrid"
databricks secrets put --scope pulsegrid --key postgres-user
databricks secrets put --scope pulsegrid --key postgres-password
```

This is the path of least resistance for a portfolio project — no tunneling,
no network configuration, works immediately.

---

## Option B — Local Docker Postgres + ngrok tunnel (fully local alternative)

If you want everything running on your own machine (the `docker-compose.yml`
in this project), a cloud Databricks cluster cannot reach `localhost:5432` on
your laptop directly — it isn't routable from Databricks' network. You need a
tunnel.

### 1. Start the local stack
```bash
docker compose up -d
```
Postgres is now listening on `localhost:5432` (mapped from the container).

### 2. Install and run ngrok (TCP tunnel)
```bash
# https://ngrok.com/download
ngrok tcp 5432
```
This prints a public forwarding address, e.g.:
```
Forwarding   tcp://0.tcp.ngrok.io:18223 -> localhost:5432
```

### 3. Use the ngrok host/port as your Postgres secrets
```bash
databricks secrets put --scope pulsegrid --key postgres-host
# paste: 0.tcp.ngrok.io

databricks secrets put --scope pulsegrid --key postgres-port
# paste: 18223
```

**Caveats:**
- Free ngrok tunnels are ephemeral — the host/port change every time you
  restart ngrok, so you'll need to update the Databricks secret each session
- This is a development convenience only — never use an exposed local tunnel
  for anything beyond a learning project
- For anything resembling production, use Option A

---

## Quick connectivity test (run as a cell in any Databricks notebook)

```python
test_df = (
    spark.read.format("jdbc")
    .option("url", f"jdbc:postgresql://{pg_host}:{pg_port}/{pg_database}")
    .option("dbtable", "motor_health_summary")
    .option("user", pg_user)
    .option("password", pg_password)
    .option("driver", "org.postgresql.Driver")
    .load()
)
display(test_df.limit(5))
# Empty result is fine if no exports have run yet -- an ERROR means the
# connection itself is broken (check host/port/firewall/credentials).
```
