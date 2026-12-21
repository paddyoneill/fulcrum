# Fulcrum

A means to an end

## Local dev

Start PostgreSQL with docker compose, and apply pgroll database initialisation
and migrations.

```bash
$ docker compose -f ./hack/docker-compose.yaml up
$ go tool pgroll init --postgres-url="postgres://postgres:dev-pg-secret@localhost:5432?sslmode=disable"
$ go tool pgroll migrate migrations --complete --postgres-url="postgres://postgres:dev-pg-secret@localhost:5432?sslmode=disable"
```
