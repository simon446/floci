package io.github.hectorvent.floci.services.rds.proxy;

/**
 * Resolves the current backend host:port for an {@link RdsAuthProxy} on every new connection.
 * Lets the writer endpoint re-target after failover and the reader endpoint round-robin
 * across readers without restarting the proxy.
 */
@FunctionalInterface
public interface BackendResolver {

    HostPort resolve();

    record HostPort(String host, int port) {
        @Override
        public String toString() {
            return host + ":" + port;
        }
    }

    static BackendResolver fixed(String host, int port) {
        HostPort target = new HostPort(host, port);
        return () -> target;
    }
}
