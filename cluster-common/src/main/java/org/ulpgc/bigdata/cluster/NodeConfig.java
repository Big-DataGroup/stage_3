package org.ulpgc.bigdata.cluster;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.nio.file.Path;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * Startup configuration shared by every node. Precedence: command-line flag
 * ({@code --name=value}), then environment variable, then default value.
 * The same JAR takes any role without recompiling.
 */
public final class NodeConfig {

    /** Flag name -> environment variable. */
    private static final Map<String, String> OPTIONS = new LinkedHashMap<>();

    static {
        OPTIONS.put("design", "SE_DESIGN");
        OPTIONS.put("role", "SE_ROLE");
        OPTIONS.put("port", "SE_PORT");
        OPTIONS.put("coordinator", "SE_COORDINATOR_URL");
        OPTIONS.put("consul-host", "SE_CONSUL_HOST");
        OPTIONS.put("worker-id", "SE_WORKER_ID");
        OPTIONS.put("data-dir", "SE_DATA_DIR");
        OPTIONS.put("ingest-threads", "SE_INGEST_THREADS");
        OPTIONS.put("index-threads", "SE_INDEX_THREADS");
        OPTIONS.put("search-threads", "SE_SEARCH_THREADS");
        OPTIONS.put("poll-ms", "SE_POLL_MS");
        OPTIONS.put("sync-ms", "SE_SYNC_MS");
        OPTIONS.put("commit-retry-ms", "SE_COMMIT_RETRY_MS");
        OPTIONS.put("lease-ms", "SE_LEASE_MS");
        OPTIONS.put("max-attempts", "SE_MAX_ATTEMPTS");
        OPTIONS.put("retry-backoff-ms", "SE_RETRY_BACKOFF_MS");
        OPTIONS.put("publish-ms", "SE_PUBLISH_MS");
        OPTIONS.put("keep-snapshots", "SE_KEEP_SNAPSHOTS");
        OPTIONS.put("gutenberg-url", "SE_GUTENBERG_URL");
        OPTIONS.put("log-search", "SE_LOG_SEARCH");
    }

    private final Map<String, String> values;
    private final String hostname;

    private NodeConfig(Map<String, String> values, String hostname) {
        this.values = values;
        this.hostname = hostname;
        roles();          // fail fast on invalid values
        design();
    }

    public static NodeConfig parse(String[] args, Map<String, String> environment) {
        Map<String, String> values = new HashMap<>();
        OPTIONS.forEach((flag, variable) -> {
            String value = environment.get(variable);
            if (value != null && !value.isBlank()) values.put(flag, value.trim());
        });
        for (String arg : args) {
            int equals = arg.indexOf('=');
            if (!arg.startsWith("--") || equals < 0) {
                throw new IllegalArgumentException("Expected --name=value, got: " + arg);
            }
            String name = arg.substring(2, equals);
            if (!OPTIONS.containsKey(name)) {
                throw new IllegalArgumentException(
                        "Unknown flag --" + name + ". Valid flags: " + OPTIONS.keySet());
            }
            values.put(name, arg.substring(equals + 1).trim());
        }
        return new NodeConfig(values, localHostname());
    }

    public static Set<Role> parseRoles(String text) {
        Set<Role> roles = EnumSet.noneOf(Role.class);
        for (String part : text.split(",")) {
            switch (part.trim().toLowerCase(Locale.ROOT)) {
                case "" -> { }
                case "none" -> { }
                case "all" -> roles.addAll(EnumSet.of(Role.INGEST, Role.INDEX, Role.SEARCH));
                case "ingest", "ingestion", "crawler" -> roles.add(Role.INGEST);
                case "index", "indexing", "indexer" -> roles.add(Role.INDEX);
                case "search" -> roles.add(Role.SEARCH);
                case "coordinator" -> roles.add(Role.COORDINATOR);
                default -> throw new IllegalArgumentException("Unknown role: " + part);
            }
        }
        if (roles.contains(Role.COORDINATOR) && roles.size() > 1) {
            throw new IllegalArgumentException(
                    "The coordinator is supporting infrastructure: start it as its own process");
        }
        return roles;
    }

    private static String localHostname() {
        try {
            return InetAddress.getLocalHost().getHostName();
        } catch (UnknownHostException e) {
            Map<String, String> env = System.getenv();
            return env.getOrDefault("COMPUTERNAME", env.getOrDefault("HOSTNAME", "unknown-host"));
        }
    }

    private String text(String name, String fallback) {
        return values.getOrDefault(name, fallback);
    }

    private long number(String name, long fallback, long minimum) {
        long value = Long.parseLong(text(name, String.valueOf(fallback)));
        if (value < minimum) {
            throw new IllegalArgumentException("--" + name + " must be at least " + minimum);
        }
        return value;
    }

    public String hostname() { return hostname; }

    public Set<Role> roles() { return parseRoles(text("role", "all")); }

    public boolean isCoordinator() { return roles().contains(Role.COORDINATOR); }

    public String design() {
        String design = text("design", "A").toUpperCase(Locale.ROOT);
        if (!design.equals("A") && !design.equals("B")) {
            throw new IllegalArgumentException("--design must be A or B");
        }
        return design;
    }

    public int port() { return (int) number("port", isCoordinator() ? 7000 : 8081, 0); }

    public String coordinatorUrl() {
        return text("coordinator", "http://localhost:7000").replaceAll("/+$", "");
    }

    /** Reserved for service discovery (design B / routing); empty when unused. */
    public String consulHost() { return text("consul-host", ""); }

    public String workerId() {
        return text("worker-id", hostname + "-" + (isCoordinator() ? "coordinator-" : "") + port());
    }

    public Path dataDir() { return Path.of(text("data-dir", "data/" + workerId())); }

    public int ingestThreads() { return (int) number("ingest-threads", 2, 1); }

    public int indexThreads() { return (int) number("index-threads", 2, 1); }

    public int searchThreads() { return (int) number("search-threads", 8, 1); }

    public long pollMillis() { return number("poll-ms", 500, 10); }

    public long syncMillis() { return number("sync-ms", 500, 10); }

    public long commitRetryMillis() { return number("commit-retry-ms", 60_000, 0); }

    public long leaseMillis() { return number("lease-ms", 30_000, 500); }

    public int maxAttempts() { return (int) number("max-attempts", 3, 1); }

    public long retryBackoffMillis() { return number("retry-backoff-ms", 2_000, 0); }

    public long publishMillis() { return number("publish-ms", 1_000, 10); }

    public int keepSnapshots() { return (int) number("keep-snapshots", 5, 1); }

    public String gutenbergUrl() {
        return text("gutenberg-url", "https://www.gutenberg.org").replaceAll("/+$", "");
    }

    public boolean logSearch() { return Boolean.parseBoolean(text("log-search", "true")); }
}
