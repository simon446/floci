package io.github.hectorvent.floci.services.rds.model;

import io.quarkus.runtime.annotations.RegisterForReflection;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

@RegisterForReflection
public class DbCluster {

    private String dbClusterIdentifier;
    private DatabaseEngine engine;
    private String engineVersion;
    private String masterUsername;
    private String masterPassword;
    private String databaseName;
    private DbInstanceStatus status;
    private DbEndpoint endpoint;
    private DbEndpoint readerEndpoint;
    private boolean iamDatabaseAuthenticationEnabled;
    private List<ClusterMember> members = new ArrayList<>();
    private String parameterGroupName;
    private String dbClusterResourceId;
    private String dbClusterArn;
    private Instant createdAt;
    private int proxyPort;          // writer endpoint port
    private int readerProxyPort;    // reader endpoint port (Aurora clusters only)

    private String dockerVolumeName;
    private String volumeId;

    // Aurora replication state — null for non-Aurora clusters
    private String replicationPassword;

    // Set on RestoreDBClusterFromSnapshot; consumed (cleared to null) when the first
    // member is added so the restore happens exactly once.
    private String restoreFromSnapshotId;

    // True when this cluster uses real streaming replication and supports FailoverDBCluster.
    // False for legacy single-container clusters (engine=postgres/mysql/mariadb).
    private boolean auroraMode;

    // Transient — not persisted. For legacy single-container clusters only.
    private transient String containerId;
    private transient String containerHost;
    private transient int containerPort;

    public DbCluster() {}

    public DbCluster(String dbClusterIdentifier, DatabaseEngine engine, String engineVersion,
                     String masterUsername, String masterPassword, String databaseName,
                     DbInstanceStatus status, DbEndpoint endpoint, DbEndpoint readerEndpoint,
                     boolean iamDatabaseAuthenticationEnabled, List<ClusterMember> members,
                     String parameterGroupName, Instant createdAt, int proxyPort) {
        this.dbClusterIdentifier = dbClusterIdentifier;
        this.engine = engine;
        this.engineVersion = engineVersion;
        this.masterUsername = masterUsername;
        this.masterPassword = masterPassword;
        this.databaseName = databaseName;
        this.status = status;
        this.endpoint = endpoint;
        this.readerEndpoint = readerEndpoint;
        this.iamDatabaseAuthenticationEnabled = iamDatabaseAuthenticationEnabled;
        this.members = members != null ? new ArrayList<>(members) : new ArrayList<>();
        this.parameterGroupName = parameterGroupName;
        this.createdAt = createdAt;
        this.proxyPort = proxyPort;
    }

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

    public DbInstanceStatus getStatus() { return status; }
    public void setStatus(DbInstanceStatus status) { this.status = status; }

    public DbEndpoint getEndpoint() { return endpoint; }
    public void setEndpoint(DbEndpoint endpoint) { this.endpoint = endpoint; }

    public DbEndpoint getReaderEndpoint() { return readerEndpoint; }
    public void setReaderEndpoint(DbEndpoint readerEndpoint) { this.readerEndpoint = readerEndpoint; }

    public boolean isIamDatabaseAuthenticationEnabled() { return iamDatabaseAuthenticationEnabled; }
    public void setIamDatabaseAuthenticationEnabled(boolean iamDatabaseAuthenticationEnabled) {
        this.iamDatabaseAuthenticationEnabled = iamDatabaseAuthenticationEnabled;
    }

    public List<ClusterMember> getMembers() { return members; }
    public void setMembers(List<ClusterMember> members) { this.members = members; }

    public String getParameterGroupName() { return parameterGroupName; }
    public void setParameterGroupName(String parameterGroupName) { this.parameterGroupName = parameterGroupName; }

    public String getDbClusterResourceId() { return dbClusterResourceId; }
    public void setDbClusterResourceId(String dbClusterResourceId) { this.dbClusterResourceId = dbClusterResourceId; }

    public String getDbClusterArn() { return dbClusterArn; }
    public void setDbClusterArn(String dbClusterArn) { this.dbClusterArn = dbClusterArn; }

    public Instant getCreatedAt() { return createdAt; }
    public void setCreatedAt(Instant createdAt) { this.createdAt = createdAt; }

    public int getProxyPort() { return proxyPort; }
    public void setProxyPort(int proxyPort) { this.proxyPort = proxyPort; }

    public int getReaderProxyPort() { return readerProxyPort; }
    public void setReaderProxyPort(int readerProxyPort) { this.readerProxyPort = readerProxyPort; }

    public String getDockerVolumeName() { return dockerVolumeName; }
    public void setDockerVolumeName(String dockerVolumeName) { this.dockerVolumeName = dockerVolumeName; }

    public String getVolumeId() { return volumeId; }
    public void setVolumeId(String volumeId) { this.volumeId = volumeId; }

    public String getReplicationPassword() { return replicationPassword; }
    public void setReplicationPassword(String replicationPassword) { this.replicationPassword = replicationPassword; }

    public String getRestoreFromSnapshotId() { return restoreFromSnapshotId; }
    public void setRestoreFromSnapshotId(String restoreFromSnapshotId) { this.restoreFromSnapshotId = restoreFromSnapshotId; }

    public boolean isAuroraMode() { return auroraMode; }
    public void setAuroraMode(boolean auroraMode) { this.auroraMode = auroraMode; }

    public String getContainerId() { return containerId; }
    public void setContainerId(String containerId) { this.containerId = containerId; }

    public String getContainerHost() { return containerHost; }
    public void setContainerHost(String containerHost) { this.containerHost = containerHost; }

    public int getContainerPort() { return containerPort; }
    public void setContainerPort(int containerPort) { this.containerPort = containerPort; }

    // ── Member helpers ────────────────────────────────────────────────────────

    public Optional<ClusterMember> findMember(String instanceId) {
        return members.stream().filter(m -> m.getDbInstanceIdentifier().equals(instanceId)).findFirst();
    }

    public Optional<ClusterMember> getPrimaryMember() {
        return members.stream().filter(ClusterMember::isWriter).findFirst();
    }

    public List<ClusterMember> getReaderMembers() {
        return members.stream().filter(m -> !m.isWriter()).toList();
    }
}
