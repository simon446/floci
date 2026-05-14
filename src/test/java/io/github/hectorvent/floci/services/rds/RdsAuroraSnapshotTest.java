package io.github.hectorvent.floci.services.rds;

import io.github.hectorvent.floci.config.EmulatorConfig;
import io.github.hectorvent.floci.core.common.AwsException;
import io.github.hectorvent.floci.core.common.RegionResolver;
import io.github.hectorvent.floci.services.rds.container.RdsContainerHandle;
import io.github.hectorvent.floci.services.rds.container.RdsContainerManager;
import io.github.hectorvent.floci.services.rds.model.DbCluster;
import io.github.hectorvent.floci.services.rds.model.DbClusterSnapshot;
import io.github.hectorvent.floci.services.rds.model.DbInstance;
import io.github.hectorvent.floci.services.rds.model.DbInstanceRole;
import io.github.hectorvent.floci.services.rds.model.DbInstanceStatus;
import io.github.hectorvent.floci.services.rds.proxy.RdsProxyManager;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Collection;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

/**
 * Unit-level coverage for Aurora cluster snapshot lifecycle and restore.
 * The {@link RdsContainerManager} is mocked, so these tests verify topology
 * and metadata behaviour without spinning up real containers.
 */
class RdsAuroraSnapshotTest {

    private RdsService rdsService;
    private RdsContainerManager containerManager;
    private RdsProxyManager proxyManager;

    @BeforeEach
    void setUp() {
        containerManager = mock(RdsContainerManager.class);
        proxyManager = mock(RdsProxyManager.class);
        RegionResolver regionResolver = new RegionResolver("us-east-1", "123456789012");

        EmulatorConfig config = mock(EmulatorConfig.class);
        EmulatorConfig.ServicesConfig servicesConfig = mock(EmulatorConfig.ServicesConfig.class);
        EmulatorConfig.RdsServiceConfig rdsConfig = mock(EmulatorConfig.RdsServiceConfig.class);
        when(config.services()).thenReturn(servicesConfig);
        when(servicesConfig.rds()).thenReturn(rdsConfig);
        when(rdsConfig.proxyBasePort()).thenReturn(7000);
        when(rdsConfig.proxyMaxPort()).thenReturn(7099);
        when(rdsConfig.defaultPostgresImage()).thenReturn("postgres:16-alpine");

        rdsService = new RdsService(containerManager, proxyManager, regionResolver, config);

        when(containerManager.startPrimary(anyString(), anyString(), anyString(),
                anyString(), anyString(), anyString(), anyString()))
                .thenAnswer(inv -> new RdsContainerHandle(
                        "cont-" + inv.getArgument(0), inv.getArgument(0), "10.0.0.1", 5432));
        when(containerManager.startStandby(anyString(), anyString(), anyString(),
                anyString(), anyString()))
                .thenAnswer(inv -> new RdsContainerHandle(
                        "cont-" + inv.getArgument(0), inv.getArgument(0), "10.0.0.2", 5432));
        when(containerManager.restoreInstanceFromSnapshot(anyString(), anyString(), anyString(), anyString()))
                .thenAnswer(inv -> new RdsContainerHandle(
                        "cont-restored-" + inv.getArgument(0), inv.getArgument(0), "10.0.0.9", 5432));
    }

    private void createAuroraCluster(String clusterId) {
        rdsService.createDbCluster(clusterId, "aurora-postgresql", "16.3",
                "postgres", "secret", "appdb", false, null);
        rdsService.createDbInstance(clusterId + "-w", "aurora-postgresql", "16.3",
                null, null, null, "db.t3.micro", 20, false, null, clusterId);
    }

    @Test
    void createSnapshotCapturesClusterCredentialsAndMarksAvailable() {
        createAuroraCluster("c1");

        DbClusterSnapshot snap = rdsService.createDbClusterSnapshot("snap-1", "c1");

        assertEquals("snap-1", snap.getDbClusterSnapshotIdentifier());
        assertEquals("c1", snap.getDbClusterIdentifier());
        assertEquals(DbInstanceStatus.AVAILABLE, snap.getStatus());
        assertEquals("manual", snap.getSnapshotType());
        assertEquals("postgres", snap.getMasterUsername());
        assertEquals("secret", snap.getMasterPassword());
        assertEquals("appdb", snap.getDatabaseName());
        assertNotNull(snap.getVolumeId());
        assertNotNull(snap.getReplicationPassword());
        assertNotNull(snap.getSnapshotCreateTime());
        verify(containerManager).snapshotCluster(eq("c1-w"), anyString(), anyString(), anyString());
    }

    @Test
    void createSnapshotFailsOnDuplicateId() {
        createAuroraCluster("c1");
        rdsService.createDbClusterSnapshot("snap-1", "c1");

        AwsException ex = assertThrows(AwsException.class,
                () -> rdsService.createDbClusterSnapshot("snap-1", "c1"));
        assertEquals("DBClusterSnapshotAlreadyExistsFault", ex.getErrorCode());
    }

    @Test
    void createSnapshotFailsOnUnknownCluster() {
        AwsException ex = assertThrows(AwsException.class,
                () -> rdsService.createDbClusterSnapshot("snap-1", "nope"));
        assertEquals("DBClusterNotFoundFault", ex.getErrorCode());
    }

    @Test
    void createSnapshotFailsOnNonAuroraCluster() {
        when(containerManager.start(any(), any(), any(), any(), any(), any(), any()))
                .thenReturn(new RdsContainerHandle("c", "i", "localhost", 5432));
        rdsService.createDbCluster("legacy", "postgres", "13",
                "postgres", "secret", "appdb", false, null);

        AwsException ex = assertThrows(AwsException.class,
                () -> rdsService.createDbClusterSnapshot("snap-1", "legacy"));
        assertEquals("InvalidDBClusterStateFault", ex.getErrorCode());
        assertTrue(ex.getMessage().contains("Aurora"));
    }

    @Test
    void createSnapshotFailsWhenClusterHasNoWriter() {
        rdsService.createDbCluster("c1", "aurora-postgresql", "16.3",
                "postgres", "secret", "appdb", false, null);
        // No CreateDBInstance — cluster has zero members

        AwsException ex = assertThrows(AwsException.class,
                () -> rdsService.createDbClusterSnapshot("snap-1", "c1"));
        assertEquals("InvalidDBClusterStateFault", ex.getErrorCode());
        assertTrue(ex.getMessage().contains("writer"));
    }

    @Test
    void describeSnapshotsFiltersByIdAndCluster() {
        createAuroraCluster("c1");
        createAuroraCluster("c2");
        rdsService.createDbClusterSnapshot("snap-1", "c1");
        rdsService.createDbClusterSnapshot("snap-2", "c2");

        Collection<DbClusterSnapshot> all = rdsService.listDbClusterSnapshots(null, null);
        assertEquals(2, all.size());

        Collection<DbClusterSnapshot> bySnap = rdsService.listDbClusterSnapshots("snap-1", null);
        assertEquals(1, bySnap.size());
        assertEquals("snap-1", bySnap.iterator().next().getDbClusterSnapshotIdentifier());

        Collection<DbClusterSnapshot> byCluster = rdsService.listDbClusterSnapshots(null, "c2");
        assertEquals(1, byCluster.size());
        assertEquals("snap-2", byCluster.iterator().next().getDbClusterSnapshotIdentifier());
    }

    @Test
    void deleteSnapshotRemovesVolumeAndMetadata() {
        createAuroraCluster("c1");
        DbClusterSnapshot snap = rdsService.createDbClusterSnapshot("snap-1", "c1");
        String volumeId = snap.getVolumeId();

        rdsService.deleteDbClusterSnapshot("snap-1");

        verify(containerManager).removeSnapshotVolume(eq(volumeId));
        AwsException ex = assertThrows(AwsException.class,
                () -> rdsService.getDbClusterSnapshot("snap-1"));
        assertEquals("DBClusterSnapshotNotFoundFault", ex.getErrorCode());
    }

    @Test
    void deleteSnapshotFailsOnUnknownId() {
        AwsException ex = assertThrows(AwsException.class,
                () -> rdsService.deleteDbClusterSnapshot("nope"));
        assertEquals("DBClusterSnapshotNotFoundFault", ex.getErrorCode());
    }

    @Test
    void restoreCreatesMetadataOnlyClusterBoundToSnapshot() {
        createAuroraCluster("c1");
        DbClusterSnapshot snap = rdsService.createDbClusterSnapshot("snap-1", "c1");

        DbCluster restored = rdsService.restoreDbClusterFromSnapshot("c2", "snap-1");

        assertTrue(restored.isAuroraMode());
        assertEquals(DbInstanceStatus.AVAILABLE, restored.getStatus());
        assertEquals(snap.getMasterUsername(), restored.getMasterUsername());
        assertEquals(snap.getMasterPassword(), restored.getMasterPassword());
        assertEquals(snap.getDatabaseName(), restored.getDatabaseName());
        assertEquals(snap.getReplicationPassword(), restored.getReplicationPassword());
        assertEquals("snap-1", restored.getRestoreFromSnapshotId());
        assertTrue(restored.getMembers().isEmpty(),
                "restored cluster should have no members until CreateDBInstance");
        // No container ops yet — the snapshot volume is materialised only when an instance is added
        verify(containerManager, never()).restoreInstanceFromSnapshot(
                anyString(), anyString(), anyString(), anyString());
    }

    @Test
    void restoreFailsWhenSnapshotMissing() {
        AwsException ex = assertThrows(AwsException.class,
                () -> rdsService.restoreDbClusterFromSnapshot("c2", "nope"));
        assertEquals("DBClusterSnapshotNotFoundFault", ex.getErrorCode());
    }

    @Test
    void restoreFailsWhenTargetClusterIdAlreadyExists() {
        createAuroraCluster("c1");
        rdsService.createDbClusterSnapshot("snap-1", "c1");

        AwsException ex = assertThrows(AwsException.class,
                () -> rdsService.restoreDbClusterFromSnapshot("c1", "snap-1"));
        assertEquals("DBClusterAlreadyExistsFault", ex.getErrorCode());
    }

    @Test
    void firstInstanceAfterRestoreUsesSnapshotVolume() {
        createAuroraCluster("c1");
        DbClusterSnapshot snap = rdsService.createDbClusterSnapshot("snap-1", "c1");
        rdsService.restoreDbClusterFromSnapshot("c2", "snap-1");

        DbInstance writer = rdsService.createDbInstance("c2-w", "aurora-postgresql", "16.3",
                null, null, null, "db.t3.micro", 20, false, null, "c2");

        assertEquals(DbInstanceRole.WRITER, writer.getInstanceRole());
        // The container manager used the restore path, not startPrimary
        verify(containerManager).restoreInstanceFromSnapshot(eq("c2-w"), anyString(),
                eq(snap.getVolumeId()), anyString());
        verify(containerManager, never()).startPrimary(eq("c2-w"), anyString(), anyString(),
                anyString(), anyString(), anyString(), anyString());
        // restoreFromSnapshotId was consumed
        assertNull(rdsService.getDbCluster("c2").getRestoreFromSnapshotId());
    }

    @Test
    void secondInstanceAfterRestoreFollowsNormalStandbyFlow() {
        createAuroraCluster("c1");
        rdsService.createDbClusterSnapshot("snap-1", "c1");
        rdsService.restoreDbClusterFromSnapshot("c2", "snap-1");

        rdsService.createDbInstance("c2-w", "aurora-postgresql", "16.3",
                null, null, null, "db.t3.micro", 20, false, null, "c2");
        DbInstance reader = rdsService.createDbInstance("c2-r", "aurora-postgresql", "16.3",
                null, null, null, "db.t3.micro", 20, false, null, "c2");

        assertEquals(DbInstanceRole.READER, reader.getInstanceRole());
        // The second member uses pg_basebackup from the restored primary, not the snapshot
        verify(containerManager).startStandby(eq("c2-r"), anyString(), anyString(),
                eq("c2-w"), anyString());
    }
}
