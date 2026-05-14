#!/usr/bin/env python3
"""Local end-to-end smoke test of Aurora PostgreSQL failover through the boto3 SDK.

This is a manual developer tool — it is NOT wired into CI. The Java
integration test ``AuroraContainerIntegrationTest`` covers real-Docker
replication coverage in the standard `mvn test` run; this script
additionally exercises the SDK → HTTP → service → containers path, with
psycopg2 connecting through Floci's writer-endpoint proxy to verify that
data written before failover survives on the new writer.

Why it's not in compatibility-tests/:
  - It requires direct host access to Floci's RDS proxy ports (the writer
    endpoint is returned as ``localhost:<dynamic>``), which doesn't work
    from the compat-test container in CI.
  - It needs ``psycopg2-binary`` which would add a heavy native dep to the
    shared compat-test image for one test.

How to run::

    docker network create floci-aurora-it   # one-time, if not present
    python3 -m venv .venv
    .venv/bin/pip install boto3 psycopg2-binary pytest
    # In another terminal:
    FLOCI_SERVICES_RDS_DOCKER_NETWORK=floci-aurora-it ./mvnw quarkus:dev
    # Back here:
    .venv/bin/pytest scripts/aurora-e2e-smoke.py -v
"""

import os
import time
import uuid

import boto3
import psycopg2
import pytest
from botocore.config import Config
from botocore.exceptions import ClientError


MASTER_PASSWORD = "test-master-pw-12345"
WAIT_TIMEOUT_SECONDS = 180
ENDPOINT_URL = os.environ.get("FLOCI_ENDPOINT", "http://localhost:4566")


@pytest.fixture(scope="session")
def rds_client():
    return boto3.client(
        "rds",
        endpoint_url=ENDPOINT_URL,
        region_name="us-east-1",
        aws_access_key_id="test",
        aws_secret_access_key="test",
        config=Config(retries={"max_attempts": 1}),
    )


@pytest.fixture
def cluster_id():
    return f"aurora-it-{uuid.uuid4().hex[:8]}"


def _wait_for_status(rds_client, cluster_id, expected, timeout=WAIT_TIMEOUT_SECONDS):
    deadline = time.time() + timeout
    last_status = None
    while time.time() < deadline:
        c = rds_client.describe_db_clusters(DBClusterIdentifier=cluster_id)["DBClusters"][0]
        last_status = c["Status"]
        if last_status == expected:
            return c
        time.sleep(1)
    raise TimeoutError(f"cluster {cluster_id} did not reach {expected!r} "
                       f"within {timeout}s (last status: {last_status!r})")


def _writers(cluster):
    return [m for m in cluster["DBClusterMembers"] if m["IsClusterWriter"]]


def _readers(cluster):
    return [m for m in cluster["DBClusterMembers"] if not m["IsClusterWriter"]]


def _delete_cluster_idempotent(rds_client, cluster_id):
    """Best-effort cleanup — deletes readers, then the writer, then the cluster."""
    try:
        cluster = rds_client.describe_db_clusters(DBClusterIdentifier=cluster_id)["DBClusters"][0]
    except ClientError:
        return

    for member in _readers(cluster):
        try:
            rds_client.delete_db_instance(
                DBInstanceIdentifier=member["DBInstanceIdentifier"],
                SkipFinalSnapshot=True,
            )
        except ClientError:
            pass
    for member in _writers(cluster):
        try:
            rds_client.delete_db_instance(
                DBInstanceIdentifier=member["DBInstanceIdentifier"],
                SkipFinalSnapshot=True,
            )
        except ClientError:
            pass
    try:
        rds_client.delete_db_cluster(
            DBClusterIdentifier=cluster_id,
            SkipFinalSnapshot=True,
        )
    except ClientError:
        pass


def test_aurora_failover_end_to_end(rds_client, cluster_id):
    """Full create → write → failover → verify-survival → cleanup cycle."""
    primary_id = f"{cluster_id}-i1"
    reader_id = f"{cluster_id}-i2"

    try:
        create_resp = rds_client.create_db_cluster(
            DBClusterIdentifier=cluster_id,
            Engine="aurora-postgresql",
            MasterUsername="postgres",
            MasterUserPassword=MASTER_PASSWORD,
            DatabaseName="appdb",
        )
        cluster = create_resp["DBCluster"]
        assert cluster["Engine"] == "aurora-postgresql"
        assert cluster["Status"] == "available"
        assert cluster["DBClusterMembers"] == []
        writer_host, writer_port = cluster["Endpoint"], cluster["Port"]
        assert writer_host and writer_port > 0

        rds_client.create_db_instance(
            DBInstanceIdentifier=primary_id,
            DBClusterIdentifier=cluster_id,
            Engine="aurora-postgresql",
            DBInstanceClass="db.t3.medium",
        )
        cluster = rds_client.describe_db_clusters(DBClusterIdentifier=cluster_id)["DBClusters"][0]
        assert len(cluster["DBClusterMembers"]) == 1
        assert _writers(cluster)[0]["DBInstanceIdentifier"] == primary_id

        rds_client.create_db_instance(
            DBInstanceIdentifier=reader_id,
            DBClusterIdentifier=cluster_id,
            Engine="aurora-postgresql",
            DBInstanceClass="db.t3.medium",
        )
        cluster = rds_client.describe_db_clusters(DBClusterIdentifier=cluster_id)["DBClusters"][0]
        assert len(cluster["DBClusterMembers"]) == 2
        assert len(_writers(cluster)) == 1
        assert _writers(cluster)[0]["DBInstanceIdentifier"] == primary_id

        with psycopg2.connect(
            host=writer_host, port=writer_port, dbname="appdb",
            user="postgres", password=MASTER_PASSWORD, connect_timeout=10,
        ) as conn:
            with conn.cursor() as cur:
                cur.execute("CREATE TABLE t (id int PRIMARY KEY, note text)")
                cur.execute("INSERT INTO t VALUES (1, 'before-failover')")
            conn.commit()

        rds_client.failover_db_cluster(DBClusterIdentifier=cluster_id)
        cluster = _wait_for_status(rds_client, cluster_id, "available")

        writers_after = _writers(cluster)
        assert len(writers_after) == 1
        assert writers_after[0]["DBInstanceIdentifier"] == reader_id, (
            f"expected {reader_id} to be the new writer, got "
            f"{[m['DBInstanceIdentifier'] for m in writers_after]}"
        )
        readers_after = _readers(cluster)
        assert len(readers_after) == 1
        assert readers_after[0]["DBInstanceIdentifier"] == primary_id

        with psycopg2.connect(
            host=writer_host, port=writer_port, dbname="appdb",
            user="postgres", password=MASTER_PASSWORD, connect_timeout=10,
        ) as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT note FROM t WHERE id = 1")
                row = cur.fetchone()
                assert row is not None, "row written before failover disappeared"
                assert row[0] == "before-failover"
                cur.execute("INSERT INTO t VALUES (2, 'after-failover')")
            conn.commit()

        with pytest.raises(ClientError) as excinfo:
            rds_client.failover_db_cluster(
                DBClusterIdentifier=cluster_id,
                TargetDBInstanceIdentifier=reader_id,
            )
        assert excinfo.value.response["Error"]["Code"] == "InvalidDBInstanceState"
    finally:
        _delete_cluster_idempotent(rds_client, cluster_id)


def test_failover_unknown_cluster_returns_not_found(rds_client):
    with pytest.raises(ClientError) as excinfo:
        rds_client.failover_db_cluster(DBClusterIdentifier="does-not-exist")
    assert excinfo.value.response["Error"]["Code"] == "DBClusterNotFoundFault"


def test_failover_on_non_aurora_cluster_is_rejected(rds_client, cluster_id):
    try:
        rds_client.create_db_cluster(
            DBClusterIdentifier=cluster_id,
            Engine="postgres",
            MasterUsername="postgres",
            MasterUserPassword=MASTER_PASSWORD,
            DatabaseName="appdb",
        )
        with pytest.raises(ClientError) as excinfo:
            rds_client.failover_db_cluster(DBClusterIdentifier=cluster_id)
        assert excinfo.value.response["Error"]["Code"] == "InvalidDBClusterStateFault"
        assert "Aurora" in excinfo.value.response["Error"]["Message"]
    finally:
        _delete_cluster_idempotent(rds_client, cluster_id)


def test_failover_with_no_readers_is_rejected(rds_client, cluster_id):
    primary_id = f"{cluster_id}-i1"
    try:
        rds_client.create_db_cluster(
            DBClusterIdentifier=cluster_id,
            Engine="aurora-postgresql",
            MasterUsername="postgres",
            MasterUserPassword=MASTER_PASSWORD,
            DatabaseName="appdb",
        )
        rds_client.create_db_instance(
            DBInstanceIdentifier=primary_id,
            DBClusterIdentifier=cluster_id,
            Engine="aurora-postgresql",
            DBInstanceClass="db.t3.medium",
        )
        with pytest.raises(ClientError) as excinfo:
            rds_client.failover_db_cluster(DBClusterIdentifier=cluster_id)
        assert excinfo.value.response["Error"]["Code"] == "InvalidDBClusterStateFault"
        assert "readers" in excinfo.value.response["Error"]["Message"].lower()
    finally:
        _delete_cluster_idempotent(rds_client, cluster_id)
