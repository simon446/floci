package io.github.hectorvent.floci.services.rds.proxy;

import io.github.hectorvent.floci.services.rds.model.DatabaseEngine;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.jboss.logging.Logger;

import java.io.IOException;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Registry of all active RDS auth proxies. One proxy per DB instance, plus the
 * writer-endpoint and reader-endpoint proxies for each Aurora cluster.
 */
@ApplicationScoped
public class RdsProxyManager {

    private static final Logger LOG = Logger.getLogger(RdsProxyManager.class);

    private final RdsSigV4Validator sigV4Validator;
    private final ConcurrentHashMap<String, RdsAuthProxy> proxies = new ConcurrentHashMap<>();

    @Inject
    public RdsProxyManager(RdsSigV4Validator sigV4Validator) {
        this.sigV4Validator = sigV4Validator;
    }

    /**
     * Starts a proxy with a fixed backend (single instance, no failover).
     */
    public void startProxy(String instanceId, DatabaseEngine engine, boolean iamEnabled,
                           int proxyPort, String backendHost, int backendPort,
                           String masterUsername, String masterPassword, String dbName,
                           RdsAuthProxy.PasswordValidator passwordValidator) {
        startProxy(instanceId, engine, iamEnabled, proxyPort,
                BackendResolver.fixed(backendHost, backendPort),
                masterUsername, masterPassword, dbName, passwordValidator);
    }

    /**
     * Starts a proxy with a dynamic backend resolver — used for Aurora cluster
     * writer and reader endpoints, which need to re-target on failover.
     */
    public void startProxy(String instanceId, DatabaseEngine engine, boolean iamEnabled,
                           int proxyPort, BackendResolver backendResolver,
                           String masterUsername, String masterPassword, String dbName,
                           RdsAuthProxy.PasswordValidator passwordValidator) {
        RdsAuthProxy proxy = new RdsAuthProxy(
                instanceId, backendResolver, engine, iamEnabled,
                masterUsername, masterPassword, dbName, sigV4Validator, passwordValidator);
        try {
            proxy.start(proxyPort);
            proxies.put(instanceId, proxy);
        } catch (IOException e) {
            throw new RuntimeException("Failed to start RDS proxy for instance " + instanceId
                    + " on port " + proxyPort, e);
        }
    }

    public void stopProxy(String instanceId) {
        RdsAuthProxy proxy = proxies.remove(instanceId);
        if (proxy != null) {
            proxy.stop();
            LOG.infov("Stopped RDS proxy for instance {0}", instanceId);
        }
    }

    public void stopAll() {
        proxies.values().forEach(RdsAuthProxy::stop);
        proxies.clear();
        LOG.info("Stopped all RDS proxies");
    }
}
