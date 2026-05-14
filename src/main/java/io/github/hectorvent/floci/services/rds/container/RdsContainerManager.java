package io.github.hectorvent.floci.services.rds.container;

import io.github.hectorvent.floci.config.EmulatorConfig;
import io.github.hectorvent.floci.core.common.RegionResolver;
import io.github.hectorvent.floci.core.common.ServiceConfigAccess;
import io.github.hectorvent.floci.core.common.docker.ContainerBuilder;
import io.github.hectorvent.floci.core.common.docker.ContainerDetector;
import io.github.hectorvent.floci.core.common.docker.ContainerLifecycleManager;
import io.github.hectorvent.floci.core.common.docker.ContainerStorageHelper;
import io.github.hectorvent.floci.core.common.docker.ContainerLifecycleManager.ContainerInfo;
import io.github.hectorvent.floci.core.common.docker.ContainerLifecycleManager.EndpointInfo;
import io.github.hectorvent.floci.core.common.docker.ContainerLifecycleManager.ExecResult;
import io.github.hectorvent.floci.core.common.docker.ContainerLifecycleManager.OneShotResult;
import io.github.hectorvent.floci.core.common.docker.ContainerLogStreamer;
import io.github.hectorvent.floci.core.common.docker.ContainerSpec;
import io.github.hectorvent.floci.core.common.docker.CurrentContainerNetworkResolver;
import io.github.hectorvent.floci.services.rds.model.DatabaseEngine;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.apache.commons.compress.archivers.tar.TarArchiveEntry;
import org.apache.commons.compress.archivers.tar.TarArchiveOutputStream;
import org.jboss.logging.Logger;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.Closeable;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Manages backend Docker container lifecycle for RDS DB instances and clusters.
 * Starts postgres/mysql/mariadb containers and resolves the backend host:port for the auth proxy.
 *
 * <p>Aurora clusters use a richer set of operations: {@link #startPrimary},
 * {@link #startStandby}, {@link #promoteStandby}, and {@link #rewindAndAttachAsStandby}.
 * These orchestrate real PostgreSQL streaming replication between separate containers.
 */
@ApplicationScoped
public class RdsContainerManager {

    private static final Logger LOG = Logger.getLogger(RdsContainerManager.class);

    private static final List<String> PG_REPLICATION_FLAGS = List.of("postgres",
            "-c", "wal_level=replica",
            "-c", "max_wal_senders=10",
            "-c", "max_replication_slots=10",
            "-c", "wal_log_hints=on",
            "-c", "hot_standby=on",
            // Retain ~128 MB of WAL so pg_rewind has enough history to compute the
            // divergence diff on small/fresh clusters. Without this, freshly-created
            // clusters recycle their WAL before failover and pg_rewind falls back to
            // a full basebackup re-clone — correct but slower.
            "-c", "wal_keep_size=128MB");

    /** Dedicated PostgreSQL role for Aurora streaming replication. */
    private static final String REPLICATION_USERNAME = "floci_replicator";

    private final ContainerBuilder containerBuilder;
    private final ContainerLifecycleManager lifecycleManager;
    private final ContainerLogStreamer logStreamer;
    private final ContainerDetector containerDetector;
    private final CurrentContainerNetworkResolver currentContainerNetworkResolver;
    private final EmulatorConfig config;
    private final RegionResolver regionResolver;
    private final ServiceConfigAccess serviceConfigAccess;
    private final Map<String, RdsContainerHandle> activeContainers = new ConcurrentHashMap<>();

    @Inject
    public RdsContainerManager(ContainerBuilder containerBuilder,
                               ContainerLifecycleManager lifecycleManager,
                               ContainerLogStreamer logStreamer,
                               ContainerDetector containerDetector,
                               CurrentContainerNetworkResolver currentContainerNetworkResolver,
                               EmulatorConfig config,
                               RegionResolver regionResolver,
                               ServiceConfigAccess serviceConfigAccess) {
        this.containerBuilder = containerBuilder;
        this.lifecycleManager = lifecycleManager;
        this.logStreamer = logStreamer;
        this.containerDetector = containerDetector;
        this.currentContainerNetworkResolver = currentContainerNetworkResolver;
        this.config = config;
        this.regionResolver = regionResolver;
        this.serviceConfigAccess = serviceConfigAccess;
    }

    /**
     * Resolves how Aurora containers reach each other for streaming replication.
     *
     * <p>Two modes, no auto-created network either way:
     * <ul>
     *   <li><b>Network mode</b> — when {@code FLOCI_SERVICES_RDS_DOCKER_NETWORK} is set
     *       OR Floci is itself in a Docker container on a user-defined network. Postgres
     *       containers join that network and address each other by container name on
     *       port 5432.</li>
     *   <li><b>Loopback mode</b> — Floci runs natively on the host. Postgres containers
     *       publish dynamic host ports. Sibling containers reach each other via
     *       {@code host.docker.internal:<host-port>} (Docker Desktop on macOS/Windows
     *       provides this automatically; on Linux Floci adds the {@code host-gateway}
     *       extra-host).</li>
     * </ul>
     * No network is auto-created. Container-name scoping is provided by the existing
     * {@code floci-rds-{instanceId}} naming.
     */
    AuroraNetworking resolveAuroraNetworking() {
        Optional<String> explicit = config.services().rds().dockerNetwork()
                .filter(n -> !n.isBlank());
        if (explicit.isPresent()) {
            return AuroraNetworking.network(explicit.get());
        }
        // Reject "bridge" — CurrentContainerNetworkResolver falls back to it when
        // no user-defined network exists, but the default bridge doesn't support
        // container-name DNS, so postgres-to-postgres replication by name fails.
        Optional<String> detected = currentContainerNetworkResolver.resolveNetworkName()
                .filter(n -> !n.isBlank())
                .filter(n -> !"bridge".equals(n));
        if (detected.isPresent()) {
            return AuroraNetworking.network(detected.get());
        }
        return AuroraNetworking.loopback();
    }

    /** How an Aurora container in this cluster reaches another by instance id. */
    private ConnectionTarget peerTarget(String peerInstanceId, AuroraNetworking net) {
        if (net.networkName != null) {
            return new ConnectionTarget(containerNameFor(peerInstanceId), 5432);
        }
        RdsContainerHandle peer = activeContainers.get(peerInstanceId);
        if (peer == null) {
            throw new IllegalStateException("Aurora peer " + peerInstanceId + " is not currently running");
        }
        // Loopback mode splits two ways depending on where floci itself runs:
        //   - In a container (bridge fallback): peer.getHost() is the postgres container's
        //     IP on bridge; siblings reach each other by IP. peer.getPort() is the
        //     in-container port (5432) since withExposedPort doesn't publish.
        //   - On the host: peer.getHost() is "localhost" and peer.getPort() is the
        //     dynamic host port; from inside a sibling container, host.docker.internal
        //     routes through Docker Desktop's NAT to that host port.
        if (containerDetector.isRunningInContainer()) {
            return new ConnectionTarget(peer.getHost(), peer.getPort());
        }
        return new ConnectionTarget("host.docker.internal", peer.getPort());
    }

    /** Applies the resolved networking to a container spec builder. */
    private void applyNetworking(ContainerBuilder.Builder specBuilder, AuroraNetworking net) {
        if (net.networkName != null) {
            specBuilder.withDockerNetwork(Optional.of(net.networkName));
        } else {
            // No user-defined network — sibling postgres containers reach each other
            // via host.docker.internal + the host port published by withDynamicPort.
            specBuilder.withHostDockerInternalOnLinux();
        }
    }

    record AuroraNetworking(String networkName) {
        static AuroraNetworking network(String name) { return new AuroraNetworking(name); }
        static AuroraNetworking loopback() { return new AuroraNetworking(null); }
    }

    private record ConnectionTarget(String host, int port) {}

    public RdsContainerHandle start(String instanceId, String volumeId, DatabaseEngine engine,
                                    String image, String masterUsername,
                                    String masterPassword, String dbName) {
        LOG.infov("Starting RDS backend container for instance: {0} engine={1}", instanceId, engine);

        int enginePort = engine.defaultPort();
        String containerName = containerNameFor(instanceId);

        lifecycleManager.removeIfExists(containerName);

        List<String> envVars = buildEnvVars(engine, masterUsername, masterPassword, dbName);

        ContainerBuilder.Builder specBuilder = containerBuilder.newContainer(image)
                .withName(containerName)
                .withEnv(envVars)
                .withDockerNetwork(config.services().rds().dockerNetwork())
                .withLogRotation();

        if (!containerDetector.isRunningInContainer()) {
            specBuilder.withDynamicPort(enginePort);
        } else {
            specBuilder.withExposedPort(enginePort);
        }

        addPersistenceMounts(specBuilder, instanceId, volumeId, engine, envVars);

        List<String> cmd = buildContainerCmd(engine);
        if (!cmd.isEmpty()) {
            specBuilder.withCmd(cmd);
        }

        ContainerSpec spec = specBuilder.build();

        ContainerInfo info = lifecycleManager.createAndStart(spec);
        EndpointInfo endpoint = info.getEndpoint(enginePort);

        LOG.infov("RDS backend for instance {0}: {1}", instanceId, endpoint);

        return registerHandle(info, instanceId, endpoint);
    }

    // ── Aurora replication ────────────────────────────────────────────────────

    /**
     * Starts a PostgreSQL container configured as a replication primary.
     * <ul>
     *   <li>{@code wal_level=replica}, {@code wal_log_hints=on} for pg_rewind compatibility.</li>
     *   <li>Replication user created via a {@code /docker-entrypoint-initdb.d/} init script.</li>
     * </ul>
     */
    public RdsContainerHandle startPrimary(String instanceId, String volumeId, String image,
                                           String masterUsername, String masterPassword, String dbName,
                                           String replicationPassword) {
        LOG.infov("Starting RDS primary container for instance: {0}", instanceId);

        DatabaseEngine engine = DatabaseEngine.POSTGRES;
        int enginePort = engine.defaultPort();
        String containerName = containerNameFor(instanceId);

        lifecycleManager.removeIfExists(containerName);

        List<String> envVars = buildEnvVars(engine, masterUsername, masterPassword, dbName);

        AuroraNetworking net = resolveAuroraNetworking();
        ContainerBuilder.Builder specBuilder = containerBuilder.newContainer(image)
                .withName(containerName)
                .withEnv(envVars)
                .withLogRotation()
                .withCmd(PG_REPLICATION_FLAGS);
        applyNetworking(specBuilder, net);

        if (!containerDetector.isRunningInContainer()) {
            specBuilder.withDynamicPort(enginePort);
        } else {
            specBuilder.withExposedPort(enginePort);
        }

        addPersistenceMounts(specBuilder, instanceId, volumeId, engine, envVars);

        ContainerSpec spec = specBuilder.build();

        // Create the container without starting so we can drop in an init script.
        String containerId = lifecycleManager.create(spec);

        installReplicationInitScript(containerId, replicationPassword);

        ContainerInfo info = lifecycleManager.startCreated(containerId, spec);
        EndpointInfo endpoint = info.getEndpoint(enginePort);

        RdsContainerHandle handle = registerHandle(info, instanceId, endpoint);

        // Block until the primary accepts replication connections — otherwise the
        // first standby's pg_basebackup will hit "connection refused".
        waitForPostgresReady(info.containerId(), masterUsername, 60);

        return handle;
    }

    /**
     * Starts a PostgreSQL container configured as a streaming replication standby.
     * Runs {@code pg_basebackup} from the primary into the standby's volume, then
     * starts postgres which auto-detects {@code standby.signal} and runs in standby mode.
     */
    public RdsContainerHandle startStandby(String instanceId, String volumeId, String image,
                                           String primaryInstanceId, String replicationPassword) {
        LOG.infov("Starting RDS standby container {0} replicating from {1}", instanceId, primaryInstanceId);

        String containerName = containerNameFor(instanceId);
        lifecycleManager.removeIfExists(containerName);

        // 1. Populate the standby's volume from the primary
        runBasebackup(instanceId, volumeId, image, primaryInstanceId, replicationPassword);

        // 2. Start postgres on the populated volume — standby.signal triggers standby mode
        return startWithPopulatedVolume(instanceId, volumeId, image);
    }

    /**
     * Promotes a standby to primary in place. Issues {@code pg_ctl promote} inside the
     * running container. After promotion the container accepts writes; replication slots
     * to other standbys are unaffected by the role change.
     */
    public void promoteStandby(String containerId) {
        LOG.infov("Promoting standby container {0}", containerId);
        ExecResult result = lifecycleManager.exec(containerId,
                List.of("gosu", "postgres", "pg_ctl", "promote", "-D", "/var/lib/postgresql/data"),
                60);
        if (!result.isSuccess()) {
            throw new RuntimeException("pg_ctl promote failed (exit=" + result.exitCode()
                    + "): " + result.output());
        }
        LOG.debugv("pg_ctl promote output: {0}", result.output());
    }

    /**
     * Re-attaches an old primary to the cluster as a standby of the new primary.
     * Strategy:
     * <ol>
     *   <li>Stop the old primary container (its data dir survives in the named volume).</li>
     *   <li>Try {@code pg_rewind} to bring the old primary's WAL into line with the new primary.</li>
     *   <li>If rewind fails (timeline drift, missing wal_log_hints, etc.), wipe the volume and
     *       fall back to {@code pg_basebackup} for a full re-clone.</li>
     *   <li>Restart the old primary container — it picks up the new {@code standby.signal} and
     *       starts streaming from the new primary.</li>
     * </ol>
     */
    public RdsContainerHandle rewindAndAttachAsStandby(String oldPrimaryContainerId,
                                                       String oldPrimaryInstanceId,
                                                       String volumeId,
                                                       String image,
                                                       String newPrimaryInstanceId,
                                                       String replicationPassword) {
        LOG.infov("Re-attaching old primary {0} as standby of {1}",
                oldPrimaryInstanceId, newPrimaryInstanceId);

        // 1. Stop the old primary cleanly so pg_rewind can read its data dir
        RdsContainerHandle previous = activeContainers.remove(oldPrimaryInstanceId);
        Closeable previousLogStream = previous != null ? previous.getLogStream() : null;
        lifecycleManager.stopAndRemove(oldPrimaryContainerId, previousLogStream);

        // 2. Try pg_rewind; on failure, fall back to a full basebackup re-clone
        boolean rewindOk = tryRewind(oldPrimaryInstanceId, volumeId, image, newPrimaryInstanceId,
                replicationPassword);
        if (!rewindOk) {
            LOG.warnv("pg_rewind failed for {0}; falling back to pg_basebackup re-clone",
                    oldPrimaryInstanceId);
            runBasebackup(oldPrimaryInstanceId, volumeId, image, newPrimaryInstanceId,
                    replicationPassword);
        }

        // 3. Start the rejoined standby
        return startWithPopulatedVolume(oldPrimaryInstanceId, volumeId, image);
    }

    // ── Snapshots ─────────────────────────────────────────────────────────────

    /**
     * Captures the cluster's writer into a labeled Docker volume via {@code pg_basebackup}.
     * Unlike {@link #runBasebackup}, the {@code -R} flag is omitted so the resulting volume
     * boots as a primary, not as a standby of the source cluster.
     */
    public void snapshotCluster(String primaryInstanceId, String snapshotVolumeId,
                                String image, String replicationPassword) {
        String snapshotVolume = ContainerStorageHelper.resourceName(
                "rds-snapshot", snapshotVolumeId, snapshotVolumeId);
        lifecycleManager.ensureVolume(snapshotVolume);

        AuroraNetworking net = resolveAuroraNetworking();
        ConnectionTarget primary = peerTarget(primaryInstanceId, net);

        String script = "set -e\n"
                + "chown -R postgres:postgres /var/lib/postgresql\n"
                + "rm -rf /var/lib/postgresql/data/* /var/lib/postgresql/data/.[!.]* 2>/dev/null || true\n"
                + "gosu postgres pg_basebackup -h " + primary.host() + " -p " + primary.port()
                + " -U " + REPLICATION_USERNAME
                + " -D /var/lib/postgresql/data -P -X stream";

        ContainerBuilder.Builder specBuilder = containerBuilder.newContainer(image)
                .withName("floci-rds-snap-" + snapshotVolumeId + "-" + System.currentTimeMillis())
                .withEntrypoint(List.of("bash", "-c"))
                .withEnv("PGPASSWORD", replicationPassword)
                .withCmd(List.of(script))
                .withNamedVolume(snapshotVolume, "/var/lib/postgresql/data");
        applyNetworking(specBuilder, net);

        LOG.infov("Snapshotting writer {0} into volume {1}", primaryInstanceId, snapshotVolume);
        OneShotResult result = lifecycleManager.runOneShot(specBuilder.build(), 300);
        if (!result.isSuccess()) {
            throw new RuntimeException("Snapshot pg_basebackup failed (exit=" + result.exitCode()
                    + "): " + result.output());
        }
    }

    /** Removes the labeled snapshot volume. */
    public void removeSnapshotVolume(String snapshotVolumeId) {
        String snapshotVolume = ContainerStorageHelper.resourceName(
                "rds-snapshot", snapshotVolumeId, snapshotVolumeId);
        lifecycleManager.removeVolume(snapshotVolume);
    }

    /**
     * Populates a fresh instance volume from a snapshot volume, then starts postgres on it.
     * The copied data dir boots as a primary (pg_basebackup was taken without {@code -R}).
     */
    public RdsContainerHandle restoreInstanceFromSnapshot(String instanceId, String instanceVolumeId,
                                                          String snapshotVolumeId, String image) {
        String snapshotVolume = ContainerStorageHelper.resourceName(
                "rds-snapshot", snapshotVolumeId, snapshotVolumeId);
        String instanceVolume = ContainerStorageHelper.resourceName(
                "rds", instanceVolumeId, instanceId);
        lifecycleManager.ensureVolume(instanceVolume);

        // cp -a preserves postgres:postgres ownership captured in the snapshot.
        String script = "set -e\ncp -a /from/. /to/\n";
        ContainerBuilder.Builder specBuilder = containerBuilder.newContainer(image)
                .withName("floci-rds-restore-" + instanceId + "-" + System.currentTimeMillis())
                .withEntrypoint(List.of("bash", "-c"))
                .withCmd(List.of(script))
                .withNamedVolume(snapshotVolume, "/from")
                .withNamedVolume(instanceVolume, "/to");

        LOG.infov("Restoring instance {0} from snapshot volume {1}", instanceId, snapshotVolume);
        OneShotResult result = lifecycleManager.runOneShot(specBuilder.build(), 300);
        if (!result.isSuccess()) {
            throw new RuntimeException("Snapshot restore copy failed (exit=" + result.exitCode()
                    + "): " + result.output());
        }

        return startWithPopulatedVolume(instanceId, instanceVolumeId, image);
    }

    // ── Internal helpers ──────────────────────────────────────────────────────

    private RdsContainerHandle startWithPopulatedVolume(String instanceId, String volumeId, String image) {
        DatabaseEngine engine = DatabaseEngine.POSTGRES;
        int enginePort = engine.defaultPort();
        String containerName = containerNameFor(instanceId);

        lifecycleManager.removeIfExists(containerName);

        AuroraNetworking net = resolveAuroraNetworking();
        ContainerBuilder.Builder specBuilder = containerBuilder.newContainer(image)
                .withName(containerName)
                .withLogRotation()
                .withCmd(PG_REPLICATION_FLAGS);
        applyNetworking(specBuilder, net);

        if (!containerDetector.isRunningInContainer()) {
            specBuilder.withDynamicPort(enginePort);
        } else {
            specBuilder.withExposedPort(enginePort);
        }

        addPersistenceMounts(specBuilder, instanceId, volumeId, engine, List.of());

        ContainerSpec spec = specBuilder.build();
        ContainerInfo info = lifecycleManager.createAndStart(spec);
        EndpointInfo endpoint = info.getEndpoint(enginePort);

        RdsContainerHandle handle = registerHandle(info, instanceId, endpoint);
        // Standbys (and rewound-as-standby) skip the entrypoint's init scripts because
        // the data dir is already populated — but we still need to wait for the listener
        // to be up before callers can connect.
        waitForPostgresReady(info.containerId(), "postgres", 60);
        return handle;
    }

    private void runBasebackup(String standbyInstanceId, String volumeId, String image,
                               String primaryInstanceId, String replicationPassword) {
        DatabaseEngine engine = DatabaseEngine.POSTGRES;
        AuroraNetworking net = resolveAuroraNetworking();
        ConnectionTarget primary = peerTarget(primaryInstanceId, net);

        // Empty the volume (in case of retries) and run pg_basebackup as the postgres user.
        // -R writes postgresql.auto.conf with primary_conninfo and creates standby.signal,
        // so the resulting volume boots as a standby.
        String script = "set -e\n"
                + "chown -R postgres:postgres /var/lib/postgresql\n"
                + "rm -rf /var/lib/postgresql/data/* /var/lib/postgresql/data/.[!.]* 2>/dev/null || true\n"
                + "gosu postgres pg_basebackup -h " + primary.host() + " -p " + primary.port()
                + " -U " + REPLICATION_USERNAME
                + " -D /var/lib/postgresql/data -R -P -X stream";

        ContainerBuilder.Builder specBuilder = containerBuilder.newContainer(image)
                .withName("floci-rds-init-" + standbyInstanceId + "-" + System.currentTimeMillis())
                .withEntrypoint(List.of("bash", "-c"))
                .withEnv("PGPASSWORD", replicationPassword)
                .withCmd(List.of(script));
        applyNetworking(specBuilder, net);

        addPersistenceMounts(specBuilder, standbyInstanceId, volumeId, engine, List.of());

        ContainerSpec spec = specBuilder.build();

        LOG.infov("Running pg_basebackup helper: {0} → {1}", primaryInstanceId, standbyInstanceId);
        OneShotResult result = lifecycleManager.runOneShot(spec, 300);
        if (!result.isSuccess()) {
            throw new RuntimeException("pg_basebackup failed (exit=" + result.exitCode()
                    + "): " + result.output());
        }
        LOG.debugv("pg_basebackup completed: {0}", result.output());
    }

    private boolean tryRewind(String instanceId, String volumeId, String image,
                              String newPrimaryInstanceId, String replicationPassword) {
        DatabaseEngine engine = DatabaseEngine.POSTGRES;
        AuroraNetworking net = resolveAuroraNetworking();
        ConnectionTarget newPrimary = peerTarget(newPrimaryInstanceId, net);

        // pg_rewind needs the target data dir to belong to the postgres user.
        // --write-recovery-conf (PG 12+) writes standby.signal and primary_conninfo
        // so the rewound instance boots as a standby of the new primary.
        //
        // dbname=postgres is required: pg_rewind opens a regular SQL connection (not a
        // replication connection) to query control data, and Postgres defaults dbname
        // to the username when it's omitted — there's no database named "floci_replicator".
        String sourceConn = "host=" + newPrimary.host() + " port=" + newPrimary.port()
                + " user=" + REPLICATION_USERNAME
                + " password=" + replicationPassword.replace("'", "'\\''")
                + " dbname=postgres";
        String script = "set -e\n"
                + "chown -R postgres:postgres /var/lib/postgresql\n"
                + "gosu postgres pg_rewind --target-pgdata=/var/lib/postgresql/data "
                + "--source-server='" + sourceConn + "' --write-recovery-conf";

        ContainerBuilder.Builder specBuilder = containerBuilder.newContainer(image)
                .withName("floci-rds-rewind-" + instanceId + "-" + System.currentTimeMillis())
                .withEntrypoint(List.of("bash", "-c"))
                .withEnv("PGPASSWORD", replicationPassword)
                .withCmd(List.of(script));
        applyNetworking(specBuilder, net);

        addPersistenceMounts(specBuilder, instanceId, volumeId, engine, List.of());

        ContainerSpec spec = specBuilder.build();

        try {
            OneShotResult result = lifecycleManager.runOneShot(spec, 180);
            if (result.isSuccess()) {
                LOG.debugv("pg_rewind output: {0}", result.output());
                return true;
            }
            LOG.warnv("pg_rewind exited {0}: {1}", result.exitCode(), result.output());
            return false;
        } catch (Exception e) {
            LOG.warnv("pg_rewind exception: {0}", e.getMessage());
            return false;
        }
    }

    private void installReplicationInitScript(String containerId, String replicationPassword) {
        // Two files in /docker-entrypoint-initdb.d/ — the postgres entrypoint runs them
        // in lexicographic order, before the final postgres is started.
        //   00-floci-replication.sql  — creates the replication role
        //   01-floci-pg-hba.sh         — appends "host replication … md5" to pg_hba.conf
        //                                and reloads (POSTGRES_HOST_AUTH_METHOD only
        //                                writes a "host all all all <method>" line; it
        //                                does NOT cover replication connections).
        String sqlPassword = replicationPassword.replace("'", "''");
        // SUPERUSER is required by pg_rewind for access to pg_read_binary_file /
        // pg_ls_dir / pg_stat_file on the source server. The Postgres docs list it as
        // one of the two supported configurations (the other is granting the
        // pg_read_server_files predefined role, which doesn't propagate EXECUTE on
        // these functions in the postgres:16-alpine image). Floci's replication
        // user is internal-only and never exposed through the auth proxy.
        String sql = "CREATE USER \"" + REPLICATION_USERNAME
                + "\" WITH SUPERUSER REPLICATION LOGIN PASSWORD '" + sqlPassword + "';\n";
        String hbaScript = "#!/bin/sh\n"
                + "set -e\n"
                + "echo 'host replication all all md5' >> \"$PGDATA/pg_hba.conf\"\n"
                + "psql -U \"$POSTGRES_USER\" -d postgres -c 'SELECT pg_reload_conf();'\n";
        try {
            copyFileIntoContainer(containerId, "/docker-entrypoint-initdb.d",
                    "00-floci-replication.sql", sql.getBytes(StandardCharsets.UTF_8), 0644);
            copyFileIntoContainer(containerId, "/docker-entrypoint-initdb.d",
                    "01-floci-pg-hba.sh", hbaScript.getBytes(StandardCharsets.UTF_8), 0755);
        } catch (IOException e) {
            throw new RuntimeException("Failed to install replication init scripts in container "
                    + containerId, e);
        }
    }

    private void copyFileIntoContainer(String containerId, String remotePath,
                                       String filename, byte[] content, int mode) throws IOException {
        byte[] tar = buildSingleFileTar(filename, content, mode);
        lifecycleManager.getDockerClient().copyArchiveToContainerCmd(containerId)
                .withRemotePath(remotePath)
                .withTarInputStream(new ByteArrayInputStream(tar))
                .exec();
    }

    private void waitForPostgresReady(String containerId, String user, int timeoutSeconds) {
        // Check via TCP loopback (-h 127.0.0.1) rather than the Unix socket: the
        // postgres docker-entrypoint runs init scripts against a temporary server
        // configured with listen_addresses='' (unix-only). A Unix-socket pg_isready
        // returns OK during that phase, then the temp server is shut down before
        // the final postgres starts — exec'ing SQL during that gap fails with
        // "the database system is shutting down". TCP loopback is only accepted
        // by the final postgres, so it gates correctly.
        long deadline = System.currentTimeMillis() + timeoutSeconds * 1000L;
        String checkUser = (user != null && !user.isBlank()) ? user : "postgres";
        while (System.currentTimeMillis() < deadline) {
            try {
                ExecResult r = lifecycleManager.exec(containerId,
                        List.of("pg_isready", "-h", "127.0.0.1", "-p", "5432",
                                "-U", checkUser, "-d", "postgres"), 10);
                if (r.isSuccess()) {
                    return;
                }
            } catch (Exception e) {
                LOG.debugv("pg_isready check errored: {0}", e.getMessage());
            }
            try {
                Thread.sleep(500);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
        throw new RuntimeException("Postgres in container " + containerId
                + " did not become ready within " + timeoutSeconds + "s");
    }

    private RdsContainerHandle registerHandle(ContainerInfo info, String instanceId, EndpointInfo endpoint) {
        RdsContainerHandle handle = new RdsContainerHandle(
                info.containerId(), instanceId, endpoint.host(), endpoint.port());
        activeContainers.put(instanceId, handle);

        String shortId = info.containerId().length() >= 8
                ? info.containerId().substring(0, 8)
                : info.containerId();
        String logGroup = "/aws/rds/instance/" + instanceId + "/error";
        String logStream = logStreamer.generateLogStreamName(shortId);
        String region = regionResolver.getDefaultRegion();
        Closeable logHandle = logStreamer.attach(
                info.containerId(), logGroup, logStream, region, "rds:" + instanceId);
        handle.setLogStream(logHandle);
        return handle;
    }

    public void stop(RdsContainerHandle handle) {
        if (handle == null) {
            return;
        }
        activeContainers.remove(handle.getInstanceId());
        lifecycleManager.stopAndRemove(handle.getContainerId(), handle.getLogStream());
    }

    public void stopAll() {
        List<RdsContainerHandle> handles = new ArrayList<>(activeContainers.values());
        if (!handles.isEmpty()) {
            LOG.infov("Stopping {0} RDS container(s) on shutdown", handles.size());
        }
        for (RdsContainerHandle handle : handles) {
            stop(handle);
        }
    }

    private void addPersistenceMounts(ContainerBuilder.Builder specBuilder, String instanceId,
                                      String volumeId, DatabaseEngine engine, List<String> envVars) {
        if (ContainerStorageHelper.isNamedVolumeMode(config)) {
            ContainerStorageHelper.applyStorage(
                    specBuilder, lifecycleManager, "rds", volumeId, instanceId,
                    engineDefaultDataPath(engine));
            return;
        }

        String hostDataPath = Path.of(config.storage().hostPersistentPath(), "rds", instanceId).toString();
        ContainerStorageHelper.ensureHostDir(hostDataPath);
        specBuilder.withBind(hostDataPath, engineDefaultDataPath(engine));
    }

    private static String engineDefaultDataPath(DatabaseEngine engine) {
        return switch (engine) {
            case POSTGRES -> "/var/lib/postgresql/data";
            case MYSQL, MARIADB -> "/var/lib/mysql";
        };
    }

    public void removeVolume(String instanceId, String volumeId) {
        if (ContainerStorageHelper.isNamedVolumeMode(config)) {
            ContainerStorageHelper.removeStorage(config, lifecycleManager, "rds", volumeId, instanceId);
        }
    }

    private List<String> buildEnvVars(DatabaseEngine engine, String masterUsername,
                                      String masterPassword, String dbName) {
        String effectiveUser = (masterUsername != null && !masterUsername.isBlank()) ? masterUsername : "postgres";
        String effectiveDb = (dbName != null && !dbName.isBlank()) ? dbName : effectiveUser;

        List<String> envs = new ArrayList<>();
        switch (engine) {
            case POSTGRES -> {
                envs.add("POSTGRES_USER=" + effectiveUser);
                envs.add("POSTGRES_PASSWORD=" + masterPassword);
                envs.add("POSTGRES_DB=" + effectiveDb);
                envs.add("POSTGRES_HOST_AUTH_METHOD=md5");
            }
            case MYSQL -> {
                envs.add("MYSQL_ROOT_PASSWORD=" + masterPassword);
                if (!"root".equals(effectiveUser)) {
                    envs.add("MYSQL_USER=" + effectiveUser);
                    envs.add("MYSQL_PASSWORD=" + masterPassword);
                }
                envs.add("MYSQL_DATABASE=" + effectiveDb);
            }
            case MARIADB -> {
                envs.add("MARIADB_ROOT_PASSWORD=" + masterPassword);
                if (!"root".equals(effectiveUser)) {
                    envs.add("MARIADB_USER=" + effectiveUser);
                    envs.add("MARIADB_PASSWORD=" + masterPassword);
                }
                envs.add("MARIADB_DATABASE=" + effectiveDb);
            }
        }
        return envs;
    }

    private List<String> buildContainerCmd(DatabaseEngine engine) {
        return switch (engine) {
            case MYSQL -> List.of("--default-authentication-plugin=mysql_native_password");
            case POSTGRES, MARIADB -> List.of();
        };
    }

    private static String containerNameFor(String instanceId) {
        return "floci-rds-" + instanceId;
    }

    private static byte[] buildSingleFileTar(String filename, byte[] content, int mode) throws IOException {
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        try (TarArchiveOutputStream tar = new TarArchiveOutputStream(bos)) {
            tar.setLongFileMode(TarArchiveOutputStream.LONGFILE_GNU);
            TarArchiveEntry entry = new TarArchiveEntry(filename);
            entry.setSize(content.length);
            entry.setMode(mode);
            tar.putArchiveEntry(entry);
            tar.write(content);
            tar.closeArchiveEntry();
        }
        return bos.toByteArray();
    }
}
