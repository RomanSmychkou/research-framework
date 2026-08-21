# PostgreSQL schema assets

This directory contains PostgreSQL schema initialization assets for the main
project. Docker Compose is managed only from the repository root; there is no
standalone Compose project for this database.

## Init files

- `postgresql/docker-entrypoint-initdb.d/` - schema and grant initialization
  scripts.

Init scripts run only when the root Compose volume is empty.

```bash
cd /path/to/research-framework
docker compose up -d postgresql
```

To stop PostgreSQL without removing the project volumes:

```bash
docker compose stop postgresql
```

To recreate all project database volumes and rerun initialization:

```bash
docker compose down -v
docker compose up -d clickhouse postgresql
```

The healthcheck verifies that the initialized schema matches the fingerprint
stored by the initialization scripts.
