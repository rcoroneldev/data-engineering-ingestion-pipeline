# Globant Data Engineering Challenge : Data Ingestion & API

A proof of concept that migrates historical CSV data into a SQL database and
exposes a REST API for ongoing batch ingestion, validation, and AVRO
backup/restore.

## API summary

| Endpoint | Purpose |
|---|---|
| `POST /departments/batch` | Batch-insert departments (1–1000 rows) |
| `POST /jobs/batch` | Batch-insert jobs (1–1000 rows) |
| `POST /hired_employees/batch` | Batch-insert hired employees (1–1000 rows) |
| `GET /departments` \| `/jobs` \| `/hired_employees` | List current table contents |
| `GET /invalid_records` | Audit trail of rejected rows (table, error, source, timestamp) |
| `POST /backup/{table}` | Export a table to `backups/{table}.avro` |
| `POST /backup` | Export all three tables |
| `POST /restore/{table}?mode=replace\|append` | Restore a table from its AVRO backup |


## Azure deployment 

### Diseño de Arquitectura de Solución

![Diseño de arquitectura de solución](docs/architecture-design.png)

Arquitectura de solución final

![Arquitectura de solución final](docs/azure-architecture-final.svg)

### Data Visualization — Power BI

![Dashboard de Power BI](docs/power-bi-dashboard.png)

PDF original: [docs/power-bi-dashboard.pdf](docs/power-bi-dashboard.pdf)

