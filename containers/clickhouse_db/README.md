# ClickHouse schema assets

This directory contains ClickHouse bootstrap and schema initialization assets for
the main project. Docker Compose is managed only from the repository root;
there is no standalone Compose project for this database.

## Init files

- `clickhouse/docker-entrypoint-initdb.d/` - schema and grant initialization
  scripts.

Init scripts run only when the root Compose volume is empty.

```bash
cd /path/to/research-framework
docker compose up -d clickhouse
```

To stop ClickHouse without removing the project volumes:

```bash
docker compose stop clickhouse
```

To recreate all project database volumes and rerun initialization:

```bash
docker compose down -v
docker compose up -d clickhouse postgresql
```