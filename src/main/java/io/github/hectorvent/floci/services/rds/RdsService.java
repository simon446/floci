package io.github.hectorvent.floci.services.rds;

import io.github.hectorvent.floci.config.EmulatorConfig;
import io.github.hectorvent.floci.core.common.AwsException;
import io.github.hectorvent.floci.core.common.RegionResolver;
import io.github.hectorvent.floci.core.storage.InMemoryStorage;
import io.github.hectorvent.floci.core.storage.StorageBackend;
import io.github.hectorvent.floci.services.rds.container.RdsContainerHandle;
import io.github.hectorvent.floci.services.rds.container.RdsContainerManager;
import io.github.hectorvent.floci.services.rds.model.ClusterMember;
import io.github.hectorvent.floci.services.rds.model.DatabaseEngine;
import io.github.hectorvent.floci.services.rds.model.DbCluster;
import io.github.hectorvent.floci.services.rds.model.DbClusterSnapshot;
import io.github.hectorvent.floci.services.rds.model.DbEndpoint;
import io.github.hectorvent.floci.services.rds.model.DbInstance;
import io.github.hectorvent.floci.services.rds.model.DbInstanceRole;
import io.github.hectorvent.floci.services.rds.model.DbInstanceStatus;
import io.github.hectorvent.floci.services.rds.model.DbParameterGroup;
import io.github.hectorvent.floci.services.rds.proxy.BackendResolver;
import io.github.hectorvent.floci.services.rds.proxy.RdsProxyManager;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.jboss.logging.Logger;

import java.security.SecureRandom;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Core RDS business logic — DB instances, clusters, and parameter groups.
 *
 * <p>Aurora clusters (engine {@code aurora-postgresql}) run real PostgreSQL streaming
 * replication between separate per-instance containers, with three logical endpoints:
 * a writer endpoint that re-targets on failover, a reader endpoint that round-robins
 * across readers, and a per-instance endpoint for each member.
 */
@ApplicationScoped
public class RdsService {

    private static final Logger LOG = Logger.getLogger(RdsService.class);

    private final StorageBackend<String, DbInstance> instances;
    private final StorageBackend<String, DbCluster> clusters;
    private final StorageBackend<String, DbClusterSnapshot> snapshots;
    private final StorageBackend<String, DbParameterGroup> parameterGroups;
    private final RdsContainerManager containerManager;
    private final RdsProxyManager proxyManager;
    private final RegionResolver regionResolver;
    private final EmulatorConfig config;
    private final Set<Integer> usedPorts = ConcurrentHashMap.newKeySet();
    private final ConcurrentHashMap<String, AtomicInteger> readerRoundRobin = new ConcurrentHashMap<>();

    @Inject
    public RdsService(RdsContainerManager containerManager,
                      RdsProxyManager proxyManager,
                      RegionResolver regionResolver,
                      EmulatorConfig config) {
        this.containerManager = containerManager;
        this.proxyManager = proxyManager;
        this.regionResolver = regionResolver;
        this.config = config;
        this.instances = new InMemoryStorage<>();
        this.clusters = new InMemoryStorage<>();
        this.snapshots = new InMemoryStorage<>();
        this.parameterGroups = new InMemoryStorage<>();
    }

    // ── DB Instances ──────────────────────────────────────────────────────────

    public DbInstance createDbInstance(String id, String engineParam, String engineVersion,
                                       String masterUsername, String masterPassword,
                                       String dbName, String dbInstanceClass,
                                       int allocatedStorage, boolean iamEnabled,
                                       String paramGroupName, String dbClusterIdentifier) {
        if (instances.get(id).isPresent()) {
            throw new AwsException("DBInstanceAlreadyExists",
                    "DB instance " + id + " already exists.", 400);
        }

        DbCluster cluster = null;
        if (dbClusterIdentifier != null && !dbClusterIdentifier.isBlank()) {
            cluster = clusters.get(dbClusterIdentifier).orElseThrow(() ->
                    new AwsException("DBClusterNotFoundFault",
                            "DB cluster " + dbClusterIdentifier + " not found.", 404));
        }

        DatabaseEngine engine = (cluster != null) ? cluster.getEngine() : resolveEngine(engineParam);

        if (cluster != null && cluster.isAuroraMode()) {
            return createAuroraClusterMember(id, cluster, masterUsername, masterPassword, dbName,
                    dbInstanceClass, allocatedStorage, iamEnabled, paramGroupName, engineVersion);
        }
        return createStandaloneOrLegacyClusterMember(id, engine, engineVersion, masterUsername,
                masterPassword, dbName, dbInstanceClass, allocatedStorage, iamEnabled,
                paramGroupName, cluster);
    }

    private DbInstance createStandaloneOrLegacyClusterMember(String id, DatabaseEngine engine,
            String engineVersion, String masterUsername, String masterPassword, String dbName,
            String dbInstanceClass, int allocatedStorage, boolean iamEnabled, String paramGroupName,
            DbCluster cluster) {
        int proxyPort = allocateProxyPort();

        String backendHost;
        int backendPort;
        String containerId;
        String containerHost;
        int containerPort;
        String instanceVolumeId = null;

        if (cluster != null) {
            // Legacy cluster member — share the cluster's container
            backendHost = cluster.getContainerHost();
            backendPort = cluster.getContainerPort();
            containerId = cluster.getContainerId();
            containerHost = cluster.getContainerHost();
            containerPort = cluster.getContainerPort();
        } else {
            // Standalone instance — start its own container
            String image = imageForEngine(engine);
            instanceVolumeId = String.format("%06x", new SecureRandom().nextInt(0xFFFFFF));
            RdsContainerHandle handle = containerManager.start(id, instanceVolumeId, engine, image,
                    masterUsername, masterPassword, dbName);
            backendHost = handle.getHost();
            backendPort = handle.getPort();
            containerId = handle.getContainerId();
            containerHost = handle.getHost();
            containerPort = handle.getPort();
        }

        DbEndpoint endpoint = new DbEndpoint("localhost", proxyPort);
        DbInstance instance = new DbInstance(id, engine, engineVersion, masterUsername, masterPassword,
                dbName, dbInstanceClass, allocatedStorage, DbInstanceStatus.AVAILABLE,
                endpoint, iamEnabled, paramGroupName,
                cluster != null ? cluster.getDbClusterIdentifier() : null,
                Instant.now(), proxyPort);
        instance.setContainerId(containerId);
        instance.setContainerHost(containerHost);
        instance.setContainerPort(containerPort);
        instance.setVolumeId(instanceVolumeId);
        populateArn(instance);

        String effectiveMasterUser = masterUsername != null ? masterUsername : "root";
        proxyManager.startProxy(id, engine, iamEnabled, proxyPort, backendHost, backendPort,
                effectiveMasterUser, masterPassword, dbName,
                (user, pw) -> validateDbPassword(id, user, pw));

        if (cluster != null) {
            cluster.getMembers().add(new ClusterMember(id, 1, DbInstanceRole.READER));
            clusters.put(cluster.getDbClusterIdentifier(), cluster);
        }

        instances.put(id, instance);
        LOG.infov("DB instance {0} created, engine={1}, endpoint=localhost:{2}", id, engine, proxyPort);
        return instance;
    }

    private DbInstance createAuroraClusterMember(String id, DbCluster cluster,
            String masterUsername, String masterPassword, String dbName,
            String dbInstanceClass, int allocatedStorage, boolean iamEnabled, String paramGroupName,
            String engineVersion) {
        // Aurora cluster members reuse the cluster's master credentials and database name.
        String effectiveUser = cluster.getMasterUsername();
        String effectivePassword = cluster.getMasterPassword();
        String effectiveDb = cluster.getDatabaseName();
        DatabaseEngine engine = cluster.getEngine();
        String image = imageForEngine(engine);
        String volumeId = String.format("%06x", new SecureRandom().nextInt(0xFFFFFF));

        boolean isFirstMember = cluster.getPrimaryMember().isEmpty();
        RdsContainerHandle handle;
        DbInstanceRole role;
        if (isFirstMember && cluster.getRestoreFromSnapshotId() != null) {
            // Cluster was created via RestoreDBClusterFromSnapshot — the first member
            // gets its data dir from the snapshot volume instead of a fresh initdb.
            DbClusterSnapshot snapshot = snapshots.get(cluster.getRestoreFromSnapshotId())
                    .orElseThrow(() -> new AwsException("DBClusterSnapshotNotFoundFault",
                            "DB cluster snapshot " + cluster.getRestoreFromSnapshotId()
                          + " not found.", 404));
            handle = containerManager.restoreInstanceFromSnapshot(id, volumeId,
                    snapshot.getVolumeId(), image);
            role = DbInstanceRole.WRITER;
            cluster.setRestoreFromSnapshotId(null);
        } else if (isFirstMember) {
            handle = containerManager.startPrimary(id, volumeId, image,
                    effectiveUser, effectivePassword, effectiveDb,
                    cluster.getReplicationPassword());
            role = DbInstanceRole.WRITER;
        } else {
            String primaryInstanceId = cluster.getPrimaryMember().get().getDbInstanceIdentifier();
            handle = containerManager.startStandby(id, volumeId, image, primaryInstanceId,
                    cluster.getReplicationPassword());
            role = DbInstanceRole.READER;
        }

        int proxyPort = allocateProxyPort();
        DbEndpoint endpoint = new DbEndpoint("localhost", proxyPort);
        DbInstance instance = new DbInstance(id, engine, engineVersion, effectiveUser, effectivePassword,
                effectiveDb, dbInstanceClass, allocatedStorage, DbInstanceStatus.AVAILABLE,
                endpoint, iamEnabled, paramGroupName, cluster.getDbClusterIdentifier(),
                Instant.now(), proxyPort);
        instance.setContainerId(handle.getContainerId());
        instance.setContainerHost(handle.getHost());
        instance.setContainerPort(handle.getPort());
        instance.setVolumeId(volumeId);
        instance.setInstanceRole(role);
        instance.setPromotionTier(1);
        populateArn(instance);

        // Per-instance endpoint — fixed resolver to this instance's container
        String instanceProxyKey = instanceProxyKey(id);
        proxyManager.startProxy(instanceProxyKey, engine, iamEnabled, proxyPort,
                handle.getHost(), handle.getPort(),
                effectiveUser, effectivePassword, effectiveDb,
                (user, pw) -> validateDbClusterPassword(cluster.getDbClusterIdentifier(), user, pw));

        cluster.getMembers().add(new ClusterMember(id, 1, role));
        clusters.put(cluster.getDbClusterIdentifier(), cluster);
        instances.put(id, instance);

        LOG.infov("Aurora cluster {0} member {1} created as {2}, endpoint=localhost:{3}",
                cluster.getDbClusterIdentifier(), id, role, proxyPort);
        return instance;
    }

    public DbInstance getDbInstance(String id) {
        return instances.get(id).orElseThrow(() ->
                new AwsException("DBInstanceNotFound",
                        "DB instance " + id + " not found.", 404));
    }

    public Collection<DbInstance> listDbInstances(String filterId) {
        if (filterId != null && !filterId.isBlank()) {
            return instances.scan(k -> k.equalsIgnoreCase(filterId));
        }
        return instances.scan(k -> true);
    }

    public DbInstance modifyDbInstance(String id, String newPassword, Boolean iamEnabled) {
        DbInstance instance = getDbInstance(id);
        instance.setStatus(DbInstanceStatus.AVAILABLE);
        if (newPassword != null && !newPassword.isBlank()) {
            instance.setMasterPassword(newPassword);
        }
        if (iamEnabled != null) {
            instance.setIamDatabaseAuthenticationEnabled(iamEnabled);
        }
        instances.put(id, instance);
        LOG.infov("DB instance {0} modified", id);
        return instance;
    }

    public DbInstance rebootDbInstance(String id) {
        DbInstance instance = getDbInstance(id);

        instance.setStatus(DbInstanceStatus.REBOOTING);
        instances.put(id, instance);

        String proxyKey = (instance.getInstanceRole() != null) ? instanceProxyKey(id) : id;
        proxyManager.stopProxy(proxyKey);

        if (instance.getDbClusterIdentifier() == null && instance.getContainerId() != null) {
            // Standalone — restart its container
            try {
                containerManager.stop(buildHandle(instance));
            } catch (Exception e) {
                LOG.warnv("Error stopping container during reboot of {0}: {1}", id, e.getMessage());
            }
            String image = imageForEngine(instance.getEngine());
            RdsContainerHandle handle = containerManager.start(id, instance.getVolumeId(),
                    instance.getEngine(), image,
                    instance.getMasterUsername(), instance.getMasterPassword(), instance.getDbName());
            instance.setContainerId(handle.getContainerId());
            instance.setContainerHost(handle.getHost());
            instance.setContainerPort(handle.getPort());
        }

        instance.setStatus(DbInstanceStatus.AVAILABLE);
        instances.put(id, instance);

        String effectiveMasterUser = instance.getMasterUsername() != null
                ? instance.getMasterUsername() : "root";
        proxyManager.startProxy(proxyKey, instance.getEngine(),
                instance.isIamDatabaseAuthenticationEnabled(),
                instance.getProxyPort(), instance.getContainerHost(), instance.getContainerPort(),
                effectiveMasterUser, instance.getMasterPassword(), instance.getDbName(),
                (user, pw) -> validateDbPassword(id, user, pw));

        LOG.infov("DB instance {0} rebooted", id);
        return instance;
    }

    public void deleteDbInstance(String id) {
        DbInstance instance = instances.get(id).orElseThrow(() ->
                new AwsException("DBInstanceNotFound", "DB instance " + id + " not found.", 404));

        if (instance.getStatus() == DbInstanceStatus.DELETING) {
            throw new AwsException("InvalidDBInstanceState",
                    "DB instance " + id + " is already being deleted.", 400);
        }

        String clusterId = instance.getDbClusterIdentifier();
        DbCluster cluster = (clusterId != null) ? clusters.get(clusterId).orElse(null) : null;

        // AWS: cannot delete the cluster writer while other instances exist; failover first.
        if (cluster != null && cluster.isAuroraMode() && instance.getInstanceRole() == DbInstanceRole.WRITER
                && cluster.getMembers().size() > 1) {
            throw new AwsException("InvalidDBInstanceState",
                    "Cannot delete the writer of an Aurora cluster while reader instances exist. "
                  + "Failover first or delete the readers.", 400);
        }

        instance.setStatus(DbInstanceStatus.DELETING);
        instances.put(id, instance);

        String proxyKey = (instance.getInstanceRole() != null) ? instanceProxyKey(id) : id;
        proxyManager.stopProxy(proxyKey);

        if (cluster == null || !cluster.isAuroraMode()) {
            // Standalone or legacy cluster member
            if (clusterId == null) {
                if (instance.getContainerId() != null) {
                    containerManager.stop(buildHandle(instance));
                }
                containerManager.removeVolume(instance.getDbInstanceIdentifier(), instance.getVolumeId());
            } else {
                cluster.getMembers().removeIf(m -> m.getDbInstanceIdentifier().equals(id));
                clusters.put(clusterId, cluster);
            }
        } else {
            // Aurora cluster member — stop its dedicated container and remove its volume
            if (instance.getContainerId() != null) {
                containerManager.stop(buildHandle(instance));
            }
            containerManager.removeVolume(id, instance.getVolumeId());
            cluster.getMembers().removeIf(m -> m.getDbInstanceIdentifier().equals(id));
            clusters.put(clusterId, cluster);
        }

        releaseProxyPort(instance.getProxyPort());
        instances.delete(id);
        LOG.infov("DB instance {0} deleted", id);
    }

    // ── DB Clusters ───────────────────────────────────────────────────────────

    public DbCluster createDbCluster(String id, String engineParam, String engineVersion,
                                     String masterUsername, String masterPassword,
                                     String databaseName, boolean iamEnabled,
                                     String paramGroupName) {
        if (clusters.get(id).isPresent()) {
            throw new AwsException("DBClusterAlreadyExistsFault",
                    "DB cluster " + id + " already exists.", 400);
        }

        boolean aurora = isAuroraEngine(engineParam);
        DatabaseEngine engine = resolveEngine(engineParam);

        // Only aurora-postgresql supports real replication in floci.
        if (aurora && engine != DatabaseEngine.POSTGRES) {
            throw new AwsException("InvalidParameterValue",
                    "Floci supports aurora-postgresql for Aurora clusters; "
                  + engineParam + " is not yet implemented.", 400);
        }

        return aurora
                ? createAuroraCluster(id, engineParam, engineVersion, masterUsername, masterPassword,
                                      databaseName, iamEnabled, paramGroupName)
                : createLegacyCluster(id, engineParam, engineVersion, masterUsername, masterPassword,
                                      databaseName, iamEnabled, paramGroupName);
    }

    private DbCluster createLegacyCluster(String id, String engineParam, String engineVersion,
                                          String masterUsername, String masterPassword,
                                          String databaseName, boolean iamEnabled,
                                          String paramGroupName) {
        DatabaseEngine engine = resolveEngine(engineParam);
        int proxyPort = allocateProxyPort();
        String image = imageForEngine(engine);
        String clusterVolumeId = String.format("%06x", new SecureRandom().nextInt(0xFFFFFF));

        RdsContainerHandle handle = containerManager.start(id, clusterVolumeId, engine, image,
                masterUsername, masterPassword, databaseName);

        DbEndpoint endpoint = new DbEndpoint("localhost", proxyPort);
        DbCluster cluster = new DbCluster(id, engine, engineVersion, masterUsername, masterPassword,
                databaseName, DbInstanceStatus.AVAILABLE, endpoint, endpoint,
                iamEnabled, new ArrayList<>(), paramGroupName, Instant.now(), proxyPort);
        cluster.setAuroraMode(false);
        cluster.setContainerId(handle.getContainerId());
        cluster.setContainerHost(handle.getHost());
        cluster.setContainerPort(handle.getPort());
        cluster.setVolumeId(clusterVolumeId);
        populateClusterArn(cluster);

        String effectiveMasterUser = masterUsername != null ? masterUsername : "root";
        proxyManager.startProxy(id, engine, iamEnabled, proxyPort, handle.getHost(), handle.getPort(),
                effectiveMasterUser, masterPassword, databaseName,
                (user, pw) -> validateDbClusterPassword(id, user, pw));

        clusters.put(id, cluster);
        LOG.infov("DB cluster {0} created (legacy), engine={1}, endpoint=localhost:{2}",
                id, engine, proxyPort);
        return cluster;
    }

    private DbCluster createAuroraCluster(String id, String engineParam, String engineVersion,
                                          String masterUsername, String masterPassword,
                                          String databaseName, boolean iamEnabled,
                                          String paramGroupName) {
        DatabaseEngine engine = resolveEngine(engineParam);
        int writerPort = allocateProxyPort();
        int readerPort = allocateProxyPort();
        String replicationPassword = randomReplicationPassword();

        DbEndpoint writerEndpoint = new DbEndpoint("localhost", writerPort);
        DbEndpoint readerEndpoint = new DbEndpoint("localhost", readerPort);
        DbCluster cluster = new DbCluster(id, engine, engineVersion, masterUsername, masterPassword,
                databaseName, DbInstanceStatus.AVAILABLE, writerEndpoint, readerEndpoint,
                iamEnabled, new ArrayList<>(), paramGroupName, Instant.now(), writerPort);
        cluster.setAuroraMode(true);
        cluster.setReaderProxyPort(readerPort);
        cluster.setReplicationPassword(replicationPassword);
        populateClusterArn(cluster);

        String effectiveMasterUser = masterUsername != null ? masterUsername : "postgres";

        // Writer endpoint — dynamic resolver pointing at the current primary.
        proxyManager.startProxy(writerProxyKey(id), engine, iamEnabled, writerPort,
                writerResolver(id), effectiveMasterUser, masterPassword, databaseName,
                (user, pw) -> validateDbClusterPassword(id, user, pw));

        // Reader endpoint — round-robin across reader members (falls back to writer if none).
        proxyManager.startProxy(readerProxyKey(id), engine, iamEnabled, readerPort,
                readerResolver(id), effectiveMasterUser, masterPassword, databaseName,
                (user, pw) -> validateDbClusterPassword(id, user, pw));

        clusters.put(id, cluster);
        LOG.infov("Aurora cluster {0} created (engine={1}, writer=localhost:{2}, reader=localhost:{3})",
                id, engineParam, writerPort, readerPort);
        return cluster;
    }

    public DbCluster getDbCluster(String id) {
        return clusters.get(id).orElseThrow(() ->
                new AwsException("DBClusterNotFoundFault",
                        "DB cluster " + id + " not found.", 404));
    }

    public java.util.Optional<DbCluster> findDbCluster(String id) {
        if (id == null || id.isBlank()) {
            return java.util.Optional.empty();
        }
        return clusters.get(id);
    }

    public Collection<DbCluster> listDbClusters(String filterId) {
        if (filterId != null && !filterId.isBlank()) {
            return clusters.scan(k -> k.equalsIgnoreCase(filterId));
        }
        return clusters.scan(k -> true);
    }

    public DbCluster modifyDbCluster(String id, String newPassword, Boolean iamEnabled) {
        DbCluster cluster = getDbCluster(id);
        if (newPassword != null && !newPassword.isBlank()) {
            cluster.setMasterPassword(newPassword);
        }
        if (iamEnabled != null) {
            cluster.setIamDatabaseAuthenticationEnabled(iamEnabled);
        }
        clusters.put(id, cluster);
        LOG.infov("DB cluster {0} modified", id);
        return cluster;
    }

    public void deleteDbCluster(String id) {
        DbCluster cluster = clusters.get(id).orElseThrow(() ->
                new AwsException("DBClusterNotFoundFault",
                        "DB cluster " + id + " not found.", 404));

        if (!cluster.getMembers().isEmpty()) {
            throw new AwsException("InvalidDBClusterStateFault",
                    "DB cluster " + id + " still has DB instances.", 400);
        }

        cluster.setStatus(DbInstanceStatus.DELETING);
        clusters.put(id, cluster);

        if (cluster.isAuroraMode()) {
            proxyManager.stopProxy(writerProxyKey(id));
            proxyManager.stopProxy(readerProxyKey(id));
            releaseProxyPort(cluster.getProxyPort());
            if (cluster.getReaderProxyPort() > 0) {
                releaseProxyPort(cluster.getReaderProxyPort());
            }
            readerRoundRobin.remove(id);
        } else {
            proxyManager.stopProxy(id);
            if (cluster.getContainerId() != null) {
                containerManager.stop(buildClusterHandle(cluster));
            }
            containerManager.removeVolume(id, cluster.getVolumeId());
            releaseProxyPort(cluster.getProxyPort());
        }

        clusters.delete(id);
        LOG.infov("DB cluster {0} deleted", id);
    }

    // ── Aurora failover ───────────────────────────────────────────────────────

    /**
     * Promotes a reader to writer in an Aurora cluster. If {@code targetInstanceId} is null,
     * the lowest-{@code PromotionTier} reader is chosen (ties broken arbitrarily, matching AWS).
     * The old writer is re-attached to the cluster as a reader of the new writer via
     * pg_rewind, with a pg_basebackup fallback on rewind failure.
     */
    public DbCluster failoverDbCluster(String clusterId, String targetInstanceId) {
        DbCluster cluster = getDbCluster(clusterId);
        if (!cluster.isAuroraMode()) {
            throw new AwsException("InvalidDBClusterStateFault",
                    "FailoverDBCluster requires an Aurora cluster.", 400);
        }
        if (cluster.getStatus() != DbInstanceStatus.AVAILABLE) {
            throw new AwsException("InvalidDBClusterStateFault",
                    "Cluster " + clusterId + " is in state " + cluster.getStatus()
                  + "; cannot failover.", 400);
        }

        ClusterMember currentWriter = cluster.getPrimaryMember().orElseThrow(() ->
                new AwsException("InvalidDBClusterStateFault",
                        "Cluster " + clusterId + " has no writer.", 400));

        ClusterMember target;
        if (targetInstanceId != null && !targetInstanceId.isBlank()) {
            if (targetInstanceId.equals(currentWriter.getDbInstanceIdentifier())) {
                throw new AwsException("InvalidDBInstanceState",
                        "Target " + targetInstanceId + " is already the cluster writer.", 400);
            }
            target = cluster.findMember(targetInstanceId).orElseThrow(() ->
                    new AwsException("InvalidDBInstanceState",
                            "Target instance " + targetInstanceId
                          + " is not a member of cluster " + clusterId + ".", 400));
        } else {
            target = cluster.getReaderMembers().stream()
                    .min(Comparator.comparingInt(ClusterMember::getPromotionTier))
                    .orElseThrow(() -> new AwsException("InvalidDBClusterStateFault",
                            "Cluster " + clusterId
                          + " has no readers to fail over to.", 400));
        }

        DbInstance targetInstance = getDbInstance(target.getDbInstanceIdentifier());
        DbInstance oldWriterInstance = getDbInstance(currentWriter.getDbInstanceIdentifier());

        // 1. Promote the target. After this returns, the writer endpoint resolver
        //    sees a new primary on its next connection.
        containerManager.promoteStandby(targetInstance.getContainerId());

        // 2. Swap roles in the cluster topology before re-attaching the old writer.
        cluster.findMember(currentWriter.getDbInstanceIdentifier())
                .ifPresent(m -> m.setRole(DbInstanceRole.READER));
        cluster.findMember(target.getDbInstanceIdentifier())
                .ifPresent(m -> m.setRole(DbInstanceRole.WRITER));
        targetInstance.setInstanceRole(DbInstanceRole.WRITER);
        oldWriterInstance.setInstanceRole(DbInstanceRole.READER);

        // 3. pg_rewind the old writer against the new writer, then restart it as a standby.
        String image = imageForEngine(cluster.getEngine());
        try {
            RdsContainerHandle rejoined = containerManager.rewindAndAttachAsStandby(
                    oldWriterInstance.getContainerId(),
                    oldWriterInstance.getDbInstanceIdentifier(),
                    oldWriterInstance.getVolumeId(),
                    image,
                    targetInstance.getDbInstanceIdentifier(),
                    cluster.getReplicationPassword());
            oldWriterInstance.setContainerId(rejoined.getContainerId());
            oldWriterInstance.setContainerHost(rejoined.getHost());
            oldWriterInstance.setContainerPort(rejoined.getPort());
        } catch (Exception e) {
            LOG.warnv(e, "Could not re-attach old writer {0} as standby; marking as failed",
                    oldWriterInstance.getDbInstanceIdentifier());
            oldWriterInstance.setStatus(DbInstanceStatus.FAILED);
        }

        instances.put(targetInstance.getDbInstanceIdentifier(), targetInstance);
        instances.put(oldWriterInstance.getDbInstanceIdentifier(), oldWriterInstance);
        clusters.put(clusterId, cluster);

        // 4. Refresh per-instance proxies so they bind to the (possibly new) container endpoint.
        refreshInstanceProxy(oldWriterInstance, cluster);

        LOG.infov("Cluster {0} failed over: writer is now {1} (was {2})", clusterId,
                target.getDbInstanceIdentifier(), currentWriter.getDbInstanceIdentifier());
        return cluster;
    }

    private void refreshInstanceProxy(DbInstance instance, DbCluster cluster) {
        String key = instanceProxyKey(instance.getDbInstanceIdentifier());
        proxyManager.stopProxy(key);
        proxyManager.startProxy(key, instance.getEngine(),
                instance.isIamDatabaseAuthenticationEnabled(),
                instance.getProxyPort(), instance.getContainerHost(), instance.getContainerPort(),
                instance.getMasterUsername(), instance.getMasterPassword(), instance.getDbName(),
                (user, pw) -> validateDbClusterPassword(cluster.getDbClusterIdentifier(), user, pw));
    }

    // ── Aurora snapshots ──────────────────────────────────────────────────────

    /**
     * Captures the cluster's writer into a labeled Docker volume via pg_basebackup.
     * Synchronous: returns when the snapshot is available.
     */
    public DbClusterSnapshot createDbClusterSnapshot(String snapshotId, String clusterId) {
        if (snapshots.get(snapshotId).isPresent()) {
            throw new AwsException("DBClusterSnapshotAlreadyExistsFault",
                    "DB cluster snapshot " + snapshotId + " already exists.", 400);
        }
        DbCluster cluster = getDbCluster(clusterId);
        if (!cluster.isAuroraMode()) {
            throw new AwsException("InvalidDBClusterStateFault",
                    "CreateDBClusterSnapshot requires an Aurora cluster.", 400);
        }
        ClusterMember primary = cluster.getPrimaryMember().orElseThrow(() ->
                new AwsException("InvalidDBClusterStateFault",
                        "Cluster " + clusterId + " has no writer to snapshot.", 400));

        DbInstance primaryInstance = getDbInstance(primary.getDbInstanceIdentifier());
        String volumeId = String.format("%06x", new SecureRandom().nextInt(0xFFFFFF));
        String image = imageForEngine(cluster.getEngine());

        DbClusterSnapshot snapshot = new DbClusterSnapshot(snapshotId, clusterId,
                cluster.getEngine(), cluster.getEngineVersion(),
                cluster.getMasterUsername(), cluster.getMasterPassword(),
                cluster.getDatabaseName(), primaryInstance.getAllocatedStorage(),
                DbInstanceStatus.CREATING, Instant.now(),
                "manual", volumeId, cluster.getReplicationPassword());
        populateSnapshotArn(snapshot);
        snapshots.put(snapshotId, snapshot);

        containerManager.snapshotCluster(primary.getDbInstanceIdentifier(), volumeId,
                image, cluster.getReplicationPassword());

        snapshot.setStatus(DbInstanceStatus.AVAILABLE);
        snapshots.put(snapshotId, snapshot);
        LOG.infov("DB cluster snapshot {0} created from {1}", snapshotId, clusterId);
        return snapshot;
    }

    public DbClusterSnapshot getDbClusterSnapshot(String snapshotId) {
        return snapshots.get(snapshotId).orElseThrow(() ->
                new AwsException("DBClusterSnapshotNotFoundFault",
                        "DB cluster snapshot " + snapshotId + " not found.", 404));
    }

    public Collection<DbClusterSnapshot> listDbClusterSnapshots(String snapshotIdFilter,
                                                                String clusterIdFilter) {
        return snapshots.scan(k -> true).stream()
                .filter(s -> snapshotIdFilter == null || snapshotIdFilter.isBlank()
                        || s.getDbClusterSnapshotIdentifier().equalsIgnoreCase(snapshotIdFilter))
                .filter(s -> clusterIdFilter == null || clusterIdFilter.isBlank()
                        || (s.getDbClusterIdentifier() != null
                                && s.getDbClusterIdentifier().equalsIgnoreCase(clusterIdFilter)))
                .toList();
    }

    public DbClusterSnapshot deleteDbClusterSnapshot(String snapshotId) {
        DbClusterSnapshot snapshot = getDbClusterSnapshot(snapshotId);
        snapshot.setStatus(DbInstanceStatus.DELETING);
        snapshots.put(snapshotId, snapshot);
        if (snapshot.getVolumeId() != null) {
            containerManager.removeSnapshotVolume(snapshot.getVolumeId());
        }
        snapshots.delete(snapshotId);
        LOG.infov("DB cluster snapshot {0} deleted", snapshotId);
        return snapshot;
    }

    /**
     * Creates a new Aurora cluster bound to a snapshot. The cluster is metadata-only at
     * this point — the actual data is materialised when the first DB instance is added
     * via {@link #createDbInstance(String, String, String, String, String, String, String, int, boolean, String, String)},
     * which sees {@code cluster.getRestoreFromSnapshotId()} and copies the snapshot
     * volume into the new instance's volume.
     */
    public DbCluster restoreDbClusterFromSnapshot(String newClusterId, String snapshotId) {
        if (clusters.get(newClusterId).isPresent()) {
            throw new AwsException("DBClusterAlreadyExistsFault",
                    "DB cluster " + newClusterId + " already exists.", 400);
        }
        DbClusterSnapshot snapshot = getDbClusterSnapshot(snapshotId);
        if (snapshot.getStatus() != DbInstanceStatus.AVAILABLE) {
            throw new AwsException("InvalidDBClusterSnapshotStateFault",
                    "Snapshot " + snapshotId + " is in state " + snapshot.getStatus()
                  + "; expected available.", 400);
        }

        int writerPort = allocateProxyPort();
        int readerPort = allocateProxyPort();
        DbEndpoint writerEndpoint = new DbEndpoint("localhost", writerPort);
        DbEndpoint readerEndpoint = new DbEndpoint("localhost", readerPort);
        DbCluster cluster = new DbCluster(newClusterId, snapshot.getEngine(), snapshot.getEngineVersion(),
                snapshot.getMasterUsername(), snapshot.getMasterPassword(),
                snapshot.getDatabaseName(), DbInstanceStatus.AVAILABLE,
                writerEndpoint, readerEndpoint, false,
                new ArrayList<>(), null, Instant.now(), writerPort);
        cluster.setAuroraMode(true);
        cluster.setReaderProxyPort(readerPort);
        cluster.setReplicationPassword(snapshot.getReplicationPassword());
        cluster.setRestoreFromSnapshotId(snapshotId);
        populateClusterArn(cluster);

        proxyManager.startProxy(writerProxyKey(newClusterId), snapshot.getEngine(), false, writerPort,
                writerResolver(newClusterId),
                snapshot.getMasterUsername(), snapshot.getMasterPassword(), snapshot.getDatabaseName(),
                (user, pw) -> validateDbClusterPassword(newClusterId, user, pw));
        proxyManager.startProxy(readerProxyKey(newClusterId), snapshot.getEngine(), false, readerPort,
                readerResolver(newClusterId),
                snapshot.getMasterUsername(), snapshot.getMasterPassword(), snapshot.getDatabaseName(),
                (user, pw) -> validateDbClusterPassword(newClusterId, user, pw));

        clusters.put(newClusterId, cluster);
        LOG.infov("DB cluster {0} restored from snapshot {1}", newClusterId, snapshotId);
        return cluster;
    }

    // ── Parameter Groups ──────────────────────────────────────────────────────

    public DbParameterGroup createDbParameterGroup(String name, String family, String description) {
        if (parameterGroups.get(name).isPresent()) {
            throw new AwsException("DBParameterGroupAlreadyExists",
                    "DB parameter group " + name + " already exists.", 400);
        }
        DbParameterGroup group = new DbParameterGroup(name, family, description);
        parameterGroups.put(name, group);
        return group;
    }

    public DbParameterGroup getDbParameterGroup(String name) {
        return parameterGroups.get(name).orElseThrow(() ->
                new AwsException("DBParameterGroupNotFound",
                        "DB parameter group " + name + " not found.", 404));
    }

    public Collection<DbParameterGroup> listDbParameterGroups(String filterName) {
        if (filterName != null && !filterName.isBlank()) {
            return parameterGroups.get(filterName).map(List::of).orElse(List.of());
        }
        return parameterGroups.scan(k -> true);
    }

    public void deleteDbParameterGroup(String name) {
        if (parameterGroups.get(name).isEmpty()) {
            throw new AwsException("DBParameterGroupNotFound",
                    "DB parameter group " + name + " not found.", 404);
        }
        parameterGroups.delete(name);
    }

    public DbParameterGroup modifyDbParameterGroup(String name,
                                                    java.util.Map<String, String> parameters) {
        DbParameterGroup group = getDbParameterGroup(name);
        if (parameters != null) {
            group.getParameters().putAll(parameters);
        }
        parameterGroups.put(name, group);
        return group;
    }

    // ── Password validation callbacks ─────────────────────────────────────────

    public boolean validateDbPassword(String instanceId, String clientUser, String password) {
        DbInstance instance = instances.get(instanceId).orElse(null);
        if (instance == null) {
            return false;
        }
        if (!instance.getMasterUsername().equals(clientUser)) {
            return true; // non-master user: backend is the authority
        }
        return password != null && password.equals(instance.getMasterPassword());
    }

    public boolean validateDbClusterPassword(String clusterId, String clientUser, String password) {
        DbCluster cluster = clusters.get(clusterId).orElse(null);
        if (cluster == null) {
            return false;
        }
        if (!cluster.getMasterUsername().equals(clientUser)) {
            return true; // non-master user: backend is the authority
        }
        return password != null && password.equals(cluster.getMasterPassword());
    }

    // ── Resolvers ─────────────────────────────────────────────────────────────

    private BackendResolver writerResolver(String clusterId) {
        return () -> {
            DbCluster c = clusters.get(clusterId).orElse(null);
            if (c == null) return null;
            var primary = c.getPrimaryMember().orElse(null);
            if (primary == null) return null;
            DbInstance i = instances.get(primary.getDbInstanceIdentifier()).orElse(null);
            if (i == null || i.getContainerHost() == null) return null;
            return new BackendResolver.HostPort(i.getContainerHost(), i.getContainerPort());
        };
    }

    private BackendResolver readerResolver(String clusterId) {
        AtomicInteger counter = readerRoundRobin.computeIfAbsent(clusterId, k -> new AtomicInteger());
        return () -> {
            DbCluster c = clusters.get(clusterId).orElse(null);
            if (c == null) return null;
            List<ClusterMember> readers = c.getReaderMembers();
            // AWS: when no readers exist, the reader endpoint routes to the writer.
            if (readers.isEmpty()) {
                var primary = c.getPrimaryMember().orElse(null);
                if (primary == null) return null;
                readers = List.of(primary);
            }
            int idx = Math.floorMod(counter.getAndIncrement(), readers.size());
            String instanceId = readers.get(idx).getDbInstanceIdentifier();
            DbInstance i = instances.get(instanceId).orElse(null);
            if (i == null || i.getContainerHost() == null) return null;
            return new BackendResolver.HostPort(i.getContainerHost(), i.getContainerPort());
        };
    }

    // ── Helpers ───────────────────────────────────────────────────────────────

    private DatabaseEngine resolveEngine(String engineParam) {
        if (engineParam == null) {
            return DatabaseEngine.POSTGRES;
        }
        return switch (engineParam.toLowerCase()) {
            case "postgres", "aurora-postgresql" -> DatabaseEngine.POSTGRES;
            case "mysql", "aurora-mysql", "aurora" -> DatabaseEngine.MYSQL;
            case "mariadb" -> DatabaseEngine.MARIADB;
            default -> throw new AwsException("InvalidParameterValue",
                    "Unsupported engine: " + engineParam + ". Supported: postgres, mysql, mariadb.", 400);
        };
    }

    private static boolean isAuroraEngine(String engineParam) {
        if (engineParam == null) {
            return false;
        }
        String e = engineParam.toLowerCase();
        return e.equals("aurora") || e.startsWith("aurora-");
    }

    private String imageForEngine(DatabaseEngine engine) {
        return switch (engine) {
            case POSTGRES -> config.services().rds().defaultPostgresImage();
            case MYSQL -> config.services().rds().defaultMysqlImage();
            case MARIADB -> config.services().rds().defaultMariadbImage();
        };
    }

    private int allocateProxyPort() {
        int base = config.services().rds().proxyBasePort();
        int max = config.services().rds().proxyMaxPort();
        for (int port = base; port <= max; port++) {
            if (usedPorts.add(port)) {
                return port;
            }
        }
        throw new AwsException("InsufficientDBInstanceCapacity",
                "No available proxy ports in range " + base + "-" + max, 503);
    }

    private void releaseProxyPort(int port) {
        usedPorts.remove(port);
    }

    private RdsContainerHandle buildHandle(DbInstance instance) {
        return new RdsContainerHandle(instance.getContainerId(), instance.getDbInstanceIdentifier(),
                instance.getContainerHost(), instance.getContainerPort());
    }

    private RdsContainerHandle buildClusterHandle(DbCluster cluster) {
        return new RdsContainerHandle(cluster.getContainerId(), cluster.getDbClusterIdentifier(),
                cluster.getContainerHost(), cluster.getContainerPort());
    }

    private void populateArn(DbInstance instance) {
        String region = regionResolver.getDefaultRegion();
        instance.setDbiResourceId("db-" + java.util.UUID.randomUUID().toString().replace("-", "")
                .substring(0, 24).toUpperCase());
        instance.setDbInstanceArn(regionResolver.buildArn("rds", region,
                "db:" + instance.getDbInstanceIdentifier()));
    }

    private void populateClusterArn(DbCluster cluster) {
        String region = regionResolver.getDefaultRegion();
        cluster.setDbClusterResourceId("cluster-" + java.util.UUID.randomUUID().toString()
                .replace("-", "").substring(0, 24).toUpperCase());
        cluster.setDbClusterArn(regionResolver.buildArn("rds", region,
                "cluster:" + cluster.getDbClusterIdentifier()));
    }

    private void populateSnapshotArn(DbClusterSnapshot snapshot) {
        String region = regionResolver.getDefaultRegion();
        snapshot.setDbClusterSnapshotArn(regionResolver.buildArn("rds", region,
                "cluster-snapshot:" + snapshot.getDbClusterSnapshotIdentifier()));
    }

    private static String randomReplicationPassword() {
        byte[] bytes = new byte[16];
        new SecureRandom().nextBytes(bytes);
        StringBuilder sb = new StringBuilder(32);
        for (byte b : bytes) {
            sb.append(String.format("%02x", b));
        }
        return sb.toString();
    }

    private static String writerProxyKey(String clusterId) {
        return "cluster:" + clusterId + ":writer";
    }

    private static String readerProxyKey(String clusterId) {
        return "cluster:" + clusterId + ":reader";
    }

    private static String instanceProxyKey(String instanceId) {
        return "instance:" + instanceId;
    }
}
