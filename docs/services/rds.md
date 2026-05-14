# RDS

**Protocol:** Query (XML) for management API + PostgreSQL / MySQL wire protocol for data plane
**Management Endpoint:** `POST http://localhost:4566/`
**Data Endpoint:** `localhost:<proxy-port>` (TCP)

Floci manages real PostgreSQL, MySQL, and MariaDB Docker containers and proxies TCP connections to them, including IAM authentication support.

## Supported Management Actions

| Action | Description |
|---|---|
| `CreateDBInstance` | Start a new database instance |
| `DescribeDBInstances` | List instances and their connection info |
| `DeleteDBInstance` | Stop and remove an instance |
| `ModifyDBInstance` | Update instance settings |
| `RebootDBInstance` | Restart a database instance |
| `CreateDBCluster` | Create an Aurora-compatible cluster |
| `DescribeDBClusters` | List clusters |
| `DeleteDBCluster` | Delete a cluster |
| `ModifyDBCluster` | Update cluster settings |
| `FailoverDBCluster` | Promote a reader to writer in an Aurora cluster |
| `CreateDBClusterSnapshot` | Manual snapshot of an Aurora cluster |
| `DescribeDBClusterSnapshots` | List snapshots, optionally filtered by cluster |
| `DeleteDBClusterSnapshot` | Delete a snapshot |
| `RestoreDBClusterFromSnapshot` | Create a new Aurora cluster from a snapshot |
| `CreateDBParameterGroup` | Create a parameter group |
| `DescribeDBParameterGroups` | List parameter groups |
| `DeleteDBParameterGroup` | Delete a parameter group |
| `ModifyDBParameterGroup` | Update parameter group settings |
| `DescribeDBParameters` | List parameters in a group |

## Configuration

| Variable | Default | Description |
|---|---|---|
| `FLOCI_SERVICES_RDS_ENABLED` | `true` | Enable or disable the service |
| `FLOCI_SERVICES_RDS_PROXY_BASE_PORT` | `7000` | First host port in the RDS proxy range |
| `FLOCI_SERVICES_RDS_PROXY_MAX_PORT` | `7099` | Last host port in the RDS proxy range |
| `FLOCI_SERVICES_RDS_DEFAULT_POSTGRES_IMAGE` | `postgres:16-alpine` | Docker image for PostgreSQL instances |
| `FLOCI_SERVICES_RDS_DEFAULT_MYSQL_IMAGE` | `mysql:8.0` | Docker image for MySQL instances |
| `FLOCI_SERVICES_RDS_DEFAULT_MARIADB_IMAGE` | `mariadb:11` | Docker image for MariaDB instances |

### Docker Compose

RDS requires the Docker socket and port range exposure. For private registry authentication and other Docker settings see [Docker Configuration](../configuration/docker.md).

```yaml
services:
  floci:
    image: floci/floci:latest
    ports:
      - "4566:4566"
      - "7001-7099:7001-7099"   # RDS proxy ports
    volumes:
      - /var/run/docker.sock:/var/run/docker.sock
    environment:
      FLOCI_SERVICES_DOCKER_NETWORK: my-project_default
      FLOCI_SERVICES_RDS_PROXY_BASE_PORT: "7001"
```

## Examples

```bash
export AWS_ENDPOINT_URL=http://localhost:4566

# Create a PostgreSQL instance
aws rds create-db-instance \
  --db-instance-identifier mypostgres \
  --db-instance-class db.t3.micro \
  --engine postgres \
  --master-username admin \
  --master-user-password secret123 \
  --allocated-storage 20 \
  --endpoint-url $AWS_ENDPOINT_URL

# Get connection details
aws rds describe-db-instances \
  --db-instance-identifier mypostgres \
  --query 'DBInstances[0].Endpoint' \
  --endpoint-url $AWS_ENDPOINT_URL

# Connect with psql (use the port returned above)
psql -h localhost -p 7001 -U admin

# Create a MySQL instance
aws rds create-db-instance \
  --db-instance-identifier mymysql \
  --db-instance-class db.t3.micro \
  --engine mysql \
  --master-username root \
  --master-user-password secret123 \
  --allocated-storage 20 \
  --endpoint-url $AWS_ENDPOINT_URL

# Connect with mysql client
mysql -h 127.0.0.1 -P 7002 -u root -psecret123
```

## Supported Engines

| Engine | Default image | Failover support |
|---|---|---|
| `postgres` | `postgres:16-alpine` | — |
| `mysql` | `mysql:8.0` | — |
| `mariadb` | `mariadb:11` | — |
| `aurora-postgresql` | `postgres:16-alpine` | ✅ Real streaming replication + `FailoverDBCluster` |

Override the image per-instance with the `--engine-version` flag or globally via environment variables.

## Aurora PostgreSQL clusters

Floci runs real PostgreSQL streaming replication between separate per-instance containers,
so `FailoverDBCluster` produces the same observable behavior as AWS: the writer endpoint
re-targets to a new primary, the old primary is rejoined as a reader via `pg_rewind`, and
writes made before failover are visible on the new writer.

```bash
export AWS_ENDPOINT_URL=http://localhost:4566

# 1. Create the cluster — metadata only, no container yet.
aws rds create-db-cluster \
  --db-cluster-identifier mycluster \
  --engine aurora-postgresql \
  --master-username postgres \
  --master-user-password secret \
  --database-name appdb

# 2. Add the first DB instance — becomes the cluster writer.
aws rds create-db-instance \
  --db-instance-identifier mycluster-1 \
  --db-cluster-identifier mycluster \
  --engine aurora-postgresql \
  --db-instance-class db.t3.medium

# 3. Add a reader — streams from the writer via pg_basebackup.
aws rds create-db-instance \
  --db-instance-identifier mycluster-2 \
  --db-cluster-identifier mycluster \
  --engine aurora-postgresql \
  --db-instance-class db.t3.medium

# 4. Connect to the writer endpoint and write data.
aws rds describe-db-clusters --db-cluster-identifier mycluster \
  --query 'DBClusters[0].[Endpoint,ReaderEndpoint,Port]' --output text
# → localhost  localhost  7000   (writer port differs from reader port)

PGPASSWORD=secret psql -h localhost -p 7000 -U postgres -d appdb \
  -c "CREATE TABLE t (id int); INSERT INTO t VALUES (1);"

# 5. Trigger a failover. Target is optional; if omitted, the lowest
#    PromotionTier reader is chosen.
aws rds failover-db-cluster --db-cluster-identifier mycluster

# 6. The writer endpoint now routes to mycluster-2. Existing connections
#    drop on failover (matching AWS); reconnect to see the new writer.
PGPASSWORD=secret psql -h localhost -p 7000 -U postgres -d appdb \
  -c "SELECT * FROM t;"   # → row inserted before failover is still there
```

### Endpoints

| Endpoint | Purpose |
|---|---|
| Cluster (writer) endpoint | `DBClusters[].Endpoint` — re-targets to the current primary on failover |
| Reader endpoint | `DBClusters[].ReaderEndpoint` — round-robins across reader instances, falls back to writer if no readers exist |
| Instance endpoint | `DBInstances[].Endpoint` — fixed to a specific container |

### Networking

No manual Docker network setup is required. Floci picks one of two modes automatically:

- **Loopback** (Floci runs natively on the host) — sibling containers reach each other through
  `host.docker.internal:<published-host-port>`. Postgres containers join Docker's default
  network. Works out of the box on Docker Desktop; Linux gets the `host-gateway` extra-host
  added automatically.
- **Shared network** (Floci runs inside a container) — Aurora postgres containers join Floci's
  own user-defined network (detected from Floci's container inspection) and address each other
  by container name. This is the same pattern Lambda / ECR / ElastiCache containers already use.

### Snapshots

Manual snapshots of an Aurora cluster are captured via `pg_basebackup` into a labeled
Docker volume, and restored by copying that volume into a fresh cluster's writer
instance. `CreateDBClusterSnapshot` runs synchronously and returns `Status=available`
when the volume is populated.

```bash
# Snapshot the running cluster
aws rds create-db-cluster-snapshot \
  --db-cluster-identifier mycluster \
  --db-cluster-snapshot-identifier mycluster-snap-1

# Write something post-snapshot — won't appear in the restored cluster
psql ... -c "INSERT INTO t VALUES (99, 'after-snapshot');"

# Restore into a new cluster (metadata only — the data lands when you add the writer)
aws rds restore-db-cluster-from-snapshot \
  --db-cluster-identifier mycluster-restored \
  --snapshot-identifier mycluster-snap-1 \
  --engine aurora-postgresql

aws rds create-db-instance \
  --db-instance-identifier mycluster-restored-1 \
  --db-cluster-identifier mycluster-restored \
  --engine aurora-postgresql \
  --db-instance-class db.t3.medium

# Connect to the restored cluster — sees the point-in-time state of mycluster-snap-1
psql -h $(...) -U postgres -d appdb -c "SELECT * FROM t;"
```

Snapshot limitations:

- **Manual only**: `CreateDBClusterSnapshot` is the entry point. Automated snapshots
  on `BackupRetentionPeriod` are not produced.
- **No PITR**: `RestoreDBClusterToPointInTime` is not implemented. Continuous WAL
  archiving is not configured; only discrete snapshot points are restorable.
- **No cross-region copy / sharing**: `CopyDBClusterSnapshot` and
  `ModifyDBClusterSnapshotAttribute` are not implemented.
- **No Backtrack**: Aurora's in-place time-rewind is a proprietary feature of AWS's
  storage layer and isn't reproducible locally.
- **Final snapshots on cluster delete** (`--final-db-cluster-snapshot-identifier`)
  are silently ignored — `delete-db-cluster` always proceeds.

### Limitations

- **`aurora-mysql` is not supported.** Only `aurora-postgresql` runs real streaming replication.
- **Custom endpoints** (`CreateDBClusterEndpoint`) are not implemented.
- **Cross-region Aurora Global Database** is out of scope.
- **`pg_rewind` fallback:** if rewind fails (timeline drift, missing `wal_log_hints`),
  Floci automatically falls back to a full `pg_basebackup` re-clone of the old writer
  from the new writer. If both fail, the old writer is marked `failed` and must be
  deleted and recreated to rejoin the cluster.
- **Replication user:** Floci creates a `floci_replicator` PostgreSQL role inside each
  cluster for streaming replication. Don't drop or modify it.
- **Deletion order:** you cannot delete the writer of a multi-instance cluster directly —
  failover first or delete the readers, matching AWS behavior.

## Persistence

Each DB instance and cluster gets its own named Docker volume (`floci-rds-{volumeId}`) created
automatically. No configuration is required.

| Scenario | Volume behavior |
|---|---|
| `memory` mode (default) | Volume is removed automatically when the instance is deleted |
| `persistent` / `hybrid` / `wal` | Volume is retained after delete — data survives for manual recovery |

```bash
# CI — ephemeral, volumes cleaned up on each delete
FLOCI_STORAGE_MODE=memory

# Local dev — retain DB data across Floci restarts
FLOCI_STORAGE_MODE=hybrid

# Local dev — also remove volumes immediately on delete
FLOCI_STORAGE_MODE=hybrid
FLOCI_STORAGE_PRUNE_VOLUMES_ON_DELETE=true
```

To use a host bind mount instead of a named volume (advanced), set an absolute path:

```bash
FLOCI_STORAGE_HOST_PERSISTENT_PATH=/absolute/host/path/data
```

!!! note "Docker Desktop on macOS"
    Named volumes work correctly on Docker Desktop for macOS. Bind mounts to paths inside the Floci container are not supported — use named volumes (the default).

## Authentication

The RDS auth proxy validates the master username and password at the proxy layer. All other database users are passed through directly to the backend engine — create them with standard SQL (`CREATE USER`) and connect as normal.

IAM database authentication is also supported. Set `--enable-iam-database-authentication` at instance creation time and use `aws rds generate-db-auth-token` to obtain a token.
