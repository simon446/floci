package io.github.hectorvent.floci.services.rds.model;

import io.quarkus.runtime.annotations.RegisterForReflection;

import java.time.Instant;

/**
 * A point-in-time snapshot of an Aurora cluster. The actual data lives in a
 * labeled Docker volume named {@code floci-rds-snapshot-{volumeId}} populated
 * by {@code pg_basebackup} from the cluster's writer. The volume can be
 * mounted into a fresh container to recover the cluster state.
 */
@RegisterForReflection
public class DbClusterSnapshot {

    private String dbClusterSnapshotIdentifier;
    private String dbClusterIdentifier;
    private DatabaseEngine engine;
    private String engineVersion;
    private String masterUsername;
    private String masterPassword;     // captured so restored clusters keep the same master creds
    private String databaseName;
    private int allocatedStorage;
    private DbInstanceStatus status;
    private Instant snapshotCreateTime;
    private String snapshotType;       // "manual" — automated snapshots are not produced
    private String dbClusterSnapshotArn;
    private String volumeId;           // Docker volume holding the pg_basebackup output
    private String replicationPassword;// captured so restored clusters can stream WAL

    public DbClusterSnapshot() {}

    public DbClusterSnapshot(String dbClusterSnapshotIdentifier, String dbClusterIdentifier,
                             DatabaseEngine engine, String engineVersion,
                             String masterUsername, String masterPassword,
                             String databaseName, int allocatedStorage,
                             DbInstanceStatus status, Instant snapshotCreateTime,
                             String snapshotType, String volumeId, String replicationPassword) {
        this.dbClusterSnapshotIdentifier = dbClusterSnapshotIdentifier;
        this.dbClusterIdentifier = dbClusterIdentifier;
        this.engine = engine;
        this.engineVersion = engineVersion;
        this.masterUsername = masterUsername;
        this.masterPassword = masterPassword;
        this.databaseName = databaseName;
        this.allocatedStorage = allocatedStorage;
        this.status = status;
        this.snapshotCreateTime = snapshotCreateTime;
        this.snapshotType = snapshotType;
        this.volumeId = volumeId;
        this.replicationPassword = replicationPassword;
    }

    public String getDbClusterSnapshotIdentifier() { return dbClusterSnapshotIdentifier; }
    public void setDbClusterSnapshotIdentifier(String dbClusterSnapshotIdentifier) { this.dbClusterSnapshotIdentifier = dbClusterSnapshotIdentifier; }

    public String getDbClusterIdentifier() { return dbClusterIdentifier; }
    public void setDbClusterIdentifier(String dbClusterIdentifier) { this.dbClusterIdentifier = dbClusterIdentifier; }

    public DatabaseEngine getEngine() { return engine; }
    public void setEngine(DatabaseEngine engine) { this.engine = engine; }

    public String getEngineVersion() { return engineVersion; }
    public void setEngineVersion(String engineVersion) { this.engineVersion = engineVersion; }

    public String getMasterUsername() { return masterUsername; }
    public void setMasterUsername(String masterUsername) { this.masterUsername = masterUsername; }

    public String getMasterPassword() { return masterPassword; }
    public void setMasterPassword(String masterPassword) { this.masterPassword = masterPassword; }

    public String getDatabaseName() { return databaseName; }
    public void setDatabaseName(String databaseName) { this.databaseName = databaseName; }

    public int getAllocatedStorage() { return allocatedStorage; }
    public void setAllocatedStorage(int allocatedStorage) { this.allocatedStorage = allocatedStorage; }

    public DbInstanceStatus getStatus() { return status; }
    public void setStatus(DbInstanceStatus status) { this.status = status; }

    public Instant getSnapshotCreateTime() { return snapshotCreateTime; }
    public void setSnapshotCreateTime(Instant snapshotCreateTime) { this.snapshotCreateTime = snapshotCreateTime; }

    public String getSnapshotType() { return snapshotType; }
    public void setSnapshotType(String snapshotType) { this.snapshotType = snapshotType; }

    public String getDbClusterSnapshotArn() { return dbClusterSnapshotArn; }
    public void setDbClusterSnapshotArn(String dbClusterSnapshotArn) { this.dbClusterSnapshotArn = dbClusterSnapshotArn; }

    public String getVolumeId() { return volumeId; }
    public void setVolumeId(String volumeId) { this.volumeId = volumeId; }

    public String getReplicationPassword() { return replicationPassword; }
    public void setReplicationPassword(String replicationPassword) { this.replicationPassword = replicationPassword; }
}
