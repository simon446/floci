package io.github.hectorvent.floci.services.rds;

import io.github.hectorvent.floci.config.EmulatorConfig;
import io.github.hectorvent.floci.core.common.AwsException;
import io.github.hectorvent.floci.core.common.RegionResolver;
import io.github.hectorvent.floci.services.rds.container.RdsContainerHandle;
import io.github.hectorvent.floci.services.rds.container.RdsContainerManager;
import io.github.hectorvent.floci.services.rds.model.ClusterMember;
import io.github.hectorvent.floci.services.rds.model.DbCluster;
import io.github.hectorvent.floci.services.rds.model.DbInstance;
import io.github.hectorvent.floci.services.rds.model.DbInstanceRole;
import io.github.hectorvent.floci.services.rds.model.DbInstanceStatus;
import io.github.hectorvent.floci.services.rds.proxy.RdsProxyManager;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.*;

/**
 * Unit-level coverage for Aurora cluster creation, member roles, failover validation,
 * and topology updates. The {@link RdsContainerManager} is mocked, so these tests do
 * not start real Docker containers — see the integration test for that end-to-end path.
 */
class RdsAuroraFailoverTest {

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
                        "cont-" + inv.getArgument(0), inv.getArgument(0),
                        "10.0.0." + inv.getArgument(0).toString().hashCode() % 250, 5432));
        when(containerManager.startStandby(anyString(), anyString(), anyString(),
                anyString(), anyString()))
                .thenAnswer(inv -> new RdsContainerHandle(
                        "cont-" + inv.getArgument(0), inv.getArgument(0),
                        "10.0.0." + inv.getArgument(0).toString().hashCode() % 250, 5432));
        when(containerManager.rewindAndAttachAsStandby(anyString(), anyString(), anyString(),
                anyString(), anyString(), anyString()))
                .thenAnswer(inv -> new RdsContainerHandle(
                        "cont-rewound-" + inv.getArgument(1), inv.getArgument(1),
                        "10.0.0.99", 5432));
    }

    @Test
    void createAuroraClusterIsMetadataOnly() {
        DbCluster cluster = rdsService.createDbCluster("c1", "aurora-postgresql", "16.3",
                "postgres", "secret", "appdb", false, null);

        assertTrue(cluster.isAuroraMode());
        assertEquals(DbInstanceStatus.AVAILABLE, cluster.getStatus());
        assertNotNull(cluster.getReplicationPassword());
        assertTrue(cluster.getMembers().isEmpty());
        assertTrue(cluster.getProxyPort() != cluster.getReaderProxyPort(),
                "writer and reader endpoints should have distinct proxy ports");
        // No container is started for the cluster itself.
        verifyNoInteractions(containerManager);
    }

    @Test
    void firstAuroraMemberBecomesWriter() {
        rdsService.createDbCluster("c1", "aurora-postgresql", "16.3",
                "postgres", "secret", "appdb", false, null);

        DbInstance instance = rdsService.createDbInstance("inst-1", "aurora-postgresql", "16.3",
                null, null, null, "db.t3.micro", 20, false, null, "c1");

        assertEquals(DbInstanceRole.WRITER, instance.getInstanceRole());
        verify(containerManager).startPrimary(eq("inst-1"), anyString(), anyString(),
                eq("postgres"), eq("secret"), eq("appdb"), anyString());
        DbCluster c = rdsService.getDbCluster("c1");
        assertEquals(1, c.getMembers().size());
        assertEquals("inst-1", c.getPrimaryMember().orElseThrow().getDbInstanceIdentifier());
    }

    @Test
    void secondAuroraMemberBecomesReader() {
        rdsService.createDbCluster("c1", "aurora-postgresql", "16.3",
                "postgres", "secret", "appdb", false, null);
        rdsService.createDbInstance("inst-1", "aurora-postgresql", "16.3",
                null, null, null, "db.t3.micro", 20, false, null, "c1");

        DbInstance reader = rdsService.createDbInstance("inst-2", "aurora-postgresql", "16.3",
                null, null, null, "db.t3.micro", 20, false, null, "c1");

        assertEquals(DbInstanceRole.READER, reader.getInstanceRole());
        verify(containerManager).startStandby(eq("inst-2"), anyString(), anyString(),
                eq("inst-1"), anyString());
        DbCluster c = rdsService.getDbCluster("c1");
        assertEquals(2, c.getMembers().size());
        assertEquals("inst-1", c.getPrimaryMember().orElseThrow().getDbInstanceIdentifier());
        assertEquals(1, c.getReaderMembers().size());
    }

    @Test
    void failoverPromotesReaderAndAttachesOldWriterAsReader() {
        rdsService.createDbCluster("c1", "aurora-postgresql", "16.3",
                "postgres", "secret", "appdb", false, null);
        rdsService.createDbInstance("inst-1", "aurora-postgresql", "16.3",
                null, null, null, "db.t3.micro", 20, false, null, "c1");
        rdsService.createDbInstance("inst-2", "aurora-postgresql", "16.3",
                null, null, null, "db.t3.micro", 20, false, null, "c1");

        DbCluster after = rdsService.failoverDbCluster("c1", null);

        assertEquals(DbInstanceStatus.AVAILABLE, after.getStatus());
        assertEquals("inst-2", after.getPrimaryMember().orElseThrow().getDbInstanceIdentifier());
        ClusterMember oldWriter = after.findMember("inst-1").orElseThrow();
        assertEquals(DbInstanceRole.READER, oldWriter.getRole());
        verify(containerManager).promoteStandby(anyString());
        verify(containerManager).rewindAndAttachAsStandby(anyString(), eq("inst-1"),
                anyString(), anyString(), eq("inst-2"), anyString());

        DbInstance updatedOldWriter = rdsService.getDbInstance("inst-1");
        assertEquals(DbInstanceRole.READER, updatedOldWriter.getInstanceRole());
        DbInstance updatedNewWriter = rdsService.getDbInstance("inst-2");
        assertEquals(DbInstanceRole.WRITER, updatedNewWriter.getInstanceRole());
    }

    @Test
    void failoverPicksLowestPromotionTierWhenNoTarget() {
        rdsService.createDbCluster("c1", "aurora-postgresql", "16.3",
                "postgres", "secret", "appdb", false, null);
        rdsService.createDbInstance("inst-1", "aurora-postgresql", "16.3",
                null, null, null, "db.t3.micro", 20, false, null, "c1");
        rdsService.createDbInstance("inst-high", "aurora-postgresql", "16.3",
                null, null, null, "db.t3.micro", 20, false, null, "c1");
        rdsService.createDbInstance("inst-low", "aurora-postgresql", "16.3",
                null, null, null, "db.t3.micro", 20, false, null, "c1");

        // Override tiers: inst-high tier 5, inst-low tier 0
        DbCluster c = rdsService.getDbCluster("c1");
        c.findMember("inst-high").orElseThrow().setPromotionTier(5);
        c.findMember("inst-low").orElseThrow().setPromotionTier(0);

        DbCluster after = rdsService.failoverDbCluster("c1", null);

        assertEquals("inst-low", after.getPrimaryMember().orElseThrow().getDbInstanceIdentifier());
    }

    @Test
    void failoverWithExplicitTargetHonorsIt() {
        rdsService.createDbCluster("c1", "aurora-postgresql", "16.3",
                "postgres", "secret", "appdb", false, null);
        rdsService.createDbInstance("inst-1", "aurora-postgresql", "16.3",
                null, null, null, "db.t3.micro", 20, false, null, "c1");
        rdsService.createDbInstance("inst-2", "aurora-postgresql", "16.3",
                null, null, null, "db.t3.micro", 20, false, null, "c1");
        rdsService.createDbInstance("inst-3", "aurora-postgresql", "16.3",
                null, null, null, "db.t3.micro", 20, false, null, "c1");

        DbCluster after = rdsService.failoverDbCluster("c1", "inst-3");

        assertEquals("inst-3", after.getPrimaryMember().orElseThrow().getDbInstanceIdentifier());
    }

    @Test
    void failoverFailsWhenTargetIsCurrentWriter() {
        rdsService.createDbCluster("c1", "aurora-postgresql", "16.3",
                "postgres", "secret", "appdb", false, null);
        rdsService.createDbInstance("inst-1", "aurora-postgresql", "16.3",
                null, null, null, "db.t3.micro", 20, false, null, "c1");
        rdsService.createDbInstance("inst-2", "aurora-postgresql", "16.3",
                null, null, null, "db.t3.micro", 20, false, null, "c1");

        AwsException ex = assertThrows(AwsException.class,
                () -> rdsService.failoverDbCluster("c1", "inst-1"));
        assertEquals("InvalidDBInstanceState", ex.getErrorCode());
    }

    @Test
    void failoverFailsWhenTargetIsNotAClusterMember() {
        rdsService.createDbCluster("c1", "aurora-postgresql", "16.3",
                "postgres", "secret", "appdb", false, null);
        rdsService.createDbInstance("inst-1", "aurora-postgresql", "16.3",
                null, null, null, "db.t3.micro", 20, false, null, "c1");

        AwsException ex = assertThrows(AwsException.class,
                () -> rdsService.failoverDbCluster("c1", "stranger"));
        assertEquals("InvalidDBInstanceState", ex.getErrorCode());
    }

    @Test
    void failoverFailsOnNonAuroraCluster() {
        when(containerManager.start(any(), any(), any(), any(), any(), any(), any()))
                .thenReturn(new RdsContainerHandle("cont-id", "id", "localhost", 5432));
        rdsService.createDbCluster("legacy", "postgres", "13",
                "admin", "pw", "dbname", false, null);

        AwsException ex = assertThrows(AwsException.class,
                () -> rdsService.failoverDbCluster("legacy", null));
        assertEquals("InvalidDBClusterStateFault", ex.getErrorCode());
        assertTrue(ex.getMessage().contains("Aurora"));
    }

    @Test
    void failoverFailsWhenNoReaderExists() {
        rdsService.createDbCluster("c1", "aurora-postgresql", "16.3",
                "postgres", "secret", "appdb", false, null);
        rdsService.createDbInstance("only-writer", "aurora-postgresql", "16.3",
                null, null, null, "db.t3.micro", 20, false, null, "c1");

        AwsException ex = assertThrows(AwsException.class,
                () -> rdsService.failoverDbCluster("c1", null));
        assertEquals("InvalidDBClusterStateFault", ex.getErrorCode());
        assertTrue(ex.getMessage().contains("no readers"));
    }

    @Test
    void cannotDeleteWriterWhileReadersExist() {
        rdsService.createDbCluster("c1", "aurora-postgresql", "16.3",
                "postgres", "secret", "appdb", false, null);
        rdsService.createDbInstance("inst-1", "aurora-postgresql", "16.3",
                null, null, null, "db.t3.micro", 20, false, null, "c1");
        rdsService.createDbInstance("inst-2", "aurora-postgresql", "16.3",
                null, null, null, "db.t3.micro", 20, false, null, "c1");

        AwsException ex = assertThrows(AwsException.class,
                () -> rdsService.deleteDbInstance("inst-1"));
        assertEquals("InvalidDBInstanceState", ex.getErrorCode());
        assertTrue(ex.getMessage().contains("writer"));
    }

    @Test
    void rewindFailureMarksOldWriterAsFailed() {
        rdsService.createDbCluster("c1", "aurora-postgresql", "16.3",
                "postgres", "secret", "appdb", false, null);
        rdsService.createDbInstance("inst-1", "aurora-postgresql", "16.3",
                null, null, null, "db.t3.micro", 20, false, null, "c1");
        rdsService.createDbInstance("inst-2", "aurora-postgresql", "16.3",
                null, null, null, "db.t3.micro", 20, false, null, "c1");

        // Simulate a rewind/basebackup-impossible scenario
        when(containerManager.rewindAndAttachAsStandby(anyString(), anyString(), anyString(),
                anyString(), anyString(), anyString()))
                .thenThrow(new RuntimeException("simulated rewind failure"));

        DbCluster after = rdsService.failoverDbCluster("c1", null);

        // Failover still completes — new writer is healthy
        assertEquals("inst-2", after.getPrimaryMember().orElseThrow().getDbInstanceIdentifier());
        assertEquals(DbInstanceStatus.AVAILABLE, after.getStatus());
        // Old writer is marked failed
        assertEquals(DbInstanceStatus.FAILED, rdsService.getDbInstance("inst-1").getStatus());
    }
}
