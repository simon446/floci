package io.github.hectorvent.floci.services.rds;

import io.github.hectorvent.floci.core.common.docker.ContainerLifecycleManager;
import io.github.hectorvent.floci.core.common.docker.ContainerLifecycleManager.ExecResult;
import io.github.hectorvent.floci.services.rds.container.RdsContainerHandle;
import io.github.hectorvent.floci.services.rds.container.RdsContainerManager;
import io.quarkus.test.junit.QuarkusTest;
import jakarta.inject.Inject;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Real-Docker end-to-end tests of the Aurora flow: streaming replication +
 * failover (pg_basebackup, pg_ctl promote, pg_rewind) and snapshot +
 * restore (pg_basebackup to a labeled volume, then copy into a fresh
 * instance volume). Self-skips if Docker isn't available.
 */
@QuarkusTest
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class AuroraContainerIntegrationTest {

    @Inject
    RdsContainerManager containerManager;

    @Inject
    ContainerLifecycleManager lifecycleManager;

    private final List<RdsContainerHandle> startedHandles = new ArrayList<>();
    private final List<String> volumeIds = new ArrayList<>();
    private final List<String> instanceIds = new ArrayList<>();
    private final List<String> snapshotVolumeIds = new ArrayList<>();

    @BeforeAll
    void checkDocker() {
        Assumptions.assumeTrue(dockerAvailable(), "Docker not available; skipping Aurora integration test.");
    }

    private boolean dockerAvailable() {
        try {
            lifecycleManager.getDockerClient().pingCmd().exec();
            return true;
        } catch (Exception e) {
            return false;
        }
    }

    @AfterEach
    void cleanup() {
        for (RdsContainerHandle h : startedHandles) {
            try {
                containerManager.stop(h);
            } catch (Exception ignored) {}
        }
        for (int i = 0; i < volumeIds.size(); i++) {
            try {
                containerManager.removeVolume(instanceIds.get(i), volumeIds.get(i));
            } catch (Exception ignored) {}
        }
        for (String snapshotVolumeId : snapshotVolumeIds) {
            try {
                containerManager.removeSnapshotVolume(snapshotVolumeId);
            } catch (Exception ignored) {}
        }
        startedHandles.clear();
        volumeIds.clear();
        instanceIds.clear();
        snapshotVolumeIds.clear();
    }

    @Test
    @DisplayName("Full Aurora flow: primary→standby replication, promote, pg_rewind back")
    void fullAuroraFlow() throws Exception {
        String suffix = UUID.randomUUID().toString().substring(0, 6);
        String primaryId = "ait-pri-" + suffix;
        String standbyId = "ait-std-" + suffix;
        String primaryVolume = "v" + suffix + "a";
        String standbyVolume = "v" + suffix + "b";
        String replPassword = "repl-secret-" + suffix;

        // 1. Start the primary
        RdsContainerHandle primary = containerManager.startPrimary(
                primaryId, primaryVolume, "postgres:16-alpine",
                "postgres", "master-secret", "appdb", replPassword);
        track(primary, primaryVolume, primaryId);
        assertNotNull(primary.getContainerId(), "primary container should have an id");

        // 2. Verify the primary is actually accepting writes
        execPsql(primary.getContainerId(), "postgres", "appdb",
                "CREATE TABLE t(id int, note text); INSERT INTO t VALUES (1, 'before-failover');");
        assertScalar(primary.getContainerId(), "appdb", "SELECT count(*) FROM t;", "1");

        // 3. Verify it's truly a primary (writable, not in recovery)
        assertScalar(primary.getContainerId(), "appdb", "SELECT pg_is_in_recovery();", "f");

        // 4. Start a standby — exercises pg_basebackup + streaming replication boot
        RdsContainerHandle standby = containerManager.startStandby(
                standbyId, standbyVolume, "postgres:16-alpine", primaryId, replPassword);
        track(standby, standbyVolume, standbyId);

        // 5. Wait for the standby to catch up + verify it sees the row
        waitForRowCount(standby.getContainerId(), "appdb", 1);
        assertScalar(standby.getContainerId(), "appdb", "SELECT pg_is_in_recovery();", "t");

        // 6. Standby is read-only — writes must fail
        ExecResult writeAttempt = lifecycleManager.exec(standby.getContainerId(),
                List.of("psql", "-U", "postgres", "-d", "appdb", "-c",
                        "INSERT INTO t VALUES (99, 'should-fail');"), 30);
        assertFalse(writeAttempt.isSuccess(), "standby should refuse writes, got exit=" + writeAttempt.exitCode());

        // 7. Promote the standby → it becomes the new primary
        containerManager.promoteStandby(standby.getContainerId());

        // Wait until promotion completes (pg_is_in_recovery flips to f)
        waitForScalar(standby.getContainerId(), "appdb", "SELECT pg_is_in_recovery();", "f");

        // 8. Write a new row to the new primary
        execPsql(standby.getContainerId(), "postgres", "appdb",
                "INSERT INTO t VALUES (2, 'after-failover');");
        assertScalar(standby.getContainerId(), "appdb", "SELECT count(*) FROM t;", "2");

        // 9. pg_rewind the old primary to attach as standby of the new primary
        RdsContainerHandle rejoined = containerManager.rewindAndAttachAsStandby(
                primary.getContainerId(), primaryId, primaryVolume, "postgres:16-alpine",
                standbyId, replPassword);
        replaceTracked(0, rejoined);

        // 10. Verify the old primary now sees the post-failover row (replication caught up)
        waitForRowCount(rejoined.getContainerId(), "appdb", 2);
        assertScalar(rejoined.getContainerId(), "appdb", "SELECT pg_is_in_recovery();", "t");

        // 11. Old primary should also refuse writes now
        ExecResult oldWriteAttempt = lifecycleManager.exec(rejoined.getContainerId(),
                List.of("psql", "-U", "postgres", "-d", "appdb", "-c",
                        "INSERT INTO t VALUES (98, 'should-fail-again');"), 30);
        assertFalse(oldWriteAttempt.isSuccess(),
                "rejoined old primary should refuse writes, got exit=" + oldWriteAttempt.exitCode());
    }

    @Test
    @DisplayName("Snapshot + restore: capture writer, write more, restore, verify point-in-time")
    void snapshotAndRestoreFlow() throws Exception {
        String suffix = UUID.randomUUID().toString().substring(0, 6);
        String primaryId = "ait-snap-pri-" + suffix;
        String primaryVolume = "v" + suffix + "p";
        String snapshotVolume = "s" + suffix;
        String restoredId = "ait-snap-rst-" + suffix;
        String restoredVolume = "v" + suffix + "r";
        String replPassword = "repl-secret-" + suffix;

        // 1. Start a primary and write the row we'll capture in the snapshot
        RdsContainerHandle primary = containerManager.startPrimary(
                primaryId, primaryVolume, "postgres:16-alpine",
                "postgres", "master-secret", "appdb", replPassword);
        track(primary, primaryVolume, primaryId);
        execPsql(primary.getContainerId(), "postgres", "appdb",
                "CREATE TABLE t(id int PRIMARY KEY, note text); INSERT INTO t VALUES (1, 'before-snapshot');");

        // 2. Take a snapshot — pg_basebackup into a labeled volume
        containerManager.snapshotCluster(primaryId, snapshotVolume, "postgres:16-alpine", replPassword);
        snapshotVolumeIds.add(snapshotVolume);

        // 3. Write more data after the snapshot — must NOT appear in the restored cluster
        execPsql(primary.getContainerId(), "postgres", "appdb",
                "INSERT INTO t VALUES (2, 'after-snapshot');");
        assertScalar(primary.getContainerId(), "appdb", "SELECT count(*) FROM t;", "2");

        // 4. Restore from snapshot into a new instance
        RdsContainerHandle restored = containerManager.restoreInstanceFromSnapshot(
                restoredId, restoredVolume, snapshotVolume, "postgres:16-alpine");
        track(restored, restoredVolume, restoredId);

        // 5. Restored instance is a primary (not in recovery)
        assertScalar(restored.getContainerId(), "appdb", "SELECT pg_is_in_recovery();", "f");

        // 6. Restored data matches the snapshot point-in-time — only row 1, NOT row 2
        assertScalar(restored.getContainerId(), "appdb", "SELECT count(*) FROM t;", "1");
        assertScalar(restored.getContainerId(), "appdb",
                "SELECT note FROM t WHERE id = 1;", "before-snapshot");

        // 7. Restored primary accepts new writes
        execPsql(restored.getContainerId(), "postgres", "appdb",
                "INSERT INTO t VALUES (3, 'after-restore');");
        assertScalar(restored.getContainerId(), "appdb", "SELECT count(*) FROM t;", "2");

        // 8. Source cluster is untouched by the restore
        assertScalar(primary.getContainerId(), "appdb", "SELECT count(*) FROM t;", "2");
    }

    // ── Helpers ──────────────────────────────────────────────────────────────

    private void track(RdsContainerHandle h, String volumeId, String instanceId) {
        startedHandles.add(h);
        volumeIds.add(volumeId);
        instanceIds.add(instanceId);
    }

    private void replaceTracked(int index, RdsContainerHandle newHandle) {
        startedHandles.set(index, newHandle);
    }

    private void execPsql(String containerId, String user, String db, String sql) {
        ExecResult r = lifecycleManager.exec(containerId,
                List.of("psql", "-U", user, "-d", db, "-v", "ON_ERROR_STOP=1", "-c", sql), 30);
        assertTrue(r.isSuccess(), "psql failed (exit=" + r.exitCode() + "): " + r.output());
    }

    /** Run {@code sql} expecting a single scalar result; assert it equals {@code expected}. */
    private void assertScalar(String containerId, String db, String sql, String expected) {
        ExecResult r = lifecycleManager.exec(containerId,
                List.of("psql", "-U", "postgres", "-d", db, "-tA", "-c", sql), 30);
        assertTrue(r.isSuccess(), "psql failed (exit=" + r.exitCode() + "): " + r.output());
        assertEquals(expected, r.output().trim(),
                "scalar mismatch for [" + sql + "] in " + containerId);
    }

    /** Poll the count(*) on table {@code t} until it equals {@code expected} or 30 s elapse. */
    private void waitForRowCount(String containerId, String db, int expected) throws InterruptedException {
        waitForScalar(containerId, db, "SELECT count(*) FROM t;", String.valueOf(expected));
    }

    /** Poll a scalar query until its trimmed output equals {@code expected} or 30 s elapse. */
    private void waitForScalar(String containerId, String db, String sql, String expected)
            throws InterruptedException {
        long deadline = System.currentTimeMillis() + TimeUnit.SECONDS.toMillis(30);
        String last = "<none>";
        while (System.currentTimeMillis() < deadline) {
            try {
                ExecResult r = lifecycleManager.exec(containerId,
                        List.of("psql", "-U", "postgres", "-d", db, "-tA", "-c", sql), 10);
                last = r.output().trim();
                if (r.isSuccess() && expected.equals(last)) {
                    return;
                }
            } catch (Exception ignored) {}
            Thread.sleep(500);
        }
        fail("Timeout waiting for [" + sql + "]=" + expected + " in " + containerId
                + "; last output: " + last);
    }
}
