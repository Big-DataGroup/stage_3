package org.ulpgc.bigdata.hazelcast;

import com.hazelcast.config.ClasspathXmlConfig;
import com.hazelcast.config.Config;
import com.hazelcast.config.FileSystemXmlConfig;
import com.hazelcast.config.InterfacesConfig;
import com.hazelcast.config.TcpIpConfig;
import com.hazelcast.core.Hazelcast;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.IMap;
import org.ulpgc.bigdata.model.DocumentMetadata;
import org.ulpgc.bigdata.model.Posting;

import java.io.File;
import java.io.FileNotFoundException;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.net.URI;
import java.util.Collection;
import java.util.List;

public class HazelcastClusterManager {

    public static final String INVERTED_INDEX_MAP = "distributed-inverted-index";
    public static final String DOC_METADATA_MAP = "distributed-doc-metadata";

    private final HazelcastInstance instance;

    public HazelcastClusterManager(String configPath) throws FileNotFoundException {
        this(configPath, null, List.of());
    }

    public HazelcastClusterManager(String configPath, String bindAddress, Collection<String> seedMembers)
            throws FileNotFoundException {
        Config config;
        File externalConfig = (configPath != null && !configPath.isBlank()) ? new File(configPath) : null;

        if (externalConfig != null && externalConfig.exists()) {
            config = new FileSystemXmlConfig(externalConfig);
        } else {
            config = new ClasspathXmlConfig("hazelcast.xml");
        }

        if (bindAddress != null && !bindAddress.isBlank()) {
            InterfacesConfig interfaces = config.getNetworkConfig().getInterfaces();
            interfaces.setEnabled(true).clear().addInterface(bindAddress.trim());
        }

        if (seedMembers != null && !seedMembers.isEmpty()) {
            TcpIpConfig tcpIp = config.getNetworkConfig().getJoin().getTcpIpConfig();
            tcpIp.setEnabled(true);
            for (String member : seedMembers) {
                if (member != null && !member.isBlank()) {
                    tcpIp.addMember(member.trim());
                }
            }
        }

        this.instance = Hazelcast.newHazelcastInstance(config);
        Runtime.getRuntime().addShutdownHook(new Thread(this::shutdown));
    }

    public static String detectOutboundAddress(String targetUrl) {
        try {
            URI uri = URI.create(targetUrl);
            String host = uri.getHost();
            if (host == null || host.isBlank()) return "127.0.0.1";
            int port = uri.getPort() > 0 ? uri.getPort() : 80;
            try (DatagramSocket socket = new DatagramSocket()) {
                socket.connect(new InetSocketAddress(host, port));
                if (socket.getLocalAddress().isLoopbackAddress()) return "127.0.0.1";
                String ip = socket.getLocalAddress().getHostAddress();
                if (ip != null && !ip.isBlank() && !ip.equals("0.0.0.0") && !ip.equals("::")) {
                    return ip;
                }
            }
        } catch (Exception ignored) {
        }
        return "127.0.0.1";
    }

    public HazelcastInstance getInstance() {
        return instance;
    }

    public <K, V> IMap<K, V> getInvertedIndexMap() {
        return instance.getMap(INVERTED_INDEX_MAP);
    }

    public <K, V> IMap<K, V> getDocMetadataMap() {
        return instance.getMap(DOC_METADATA_MAP);
    }

    public void shutdown() {
        if (instance != null && instance.getLifecycleService().isRunning()) {
            instance.shutdown();
        }
    }

    public IMap<String, List<Posting>> getTypedInvertedIndexMap() {
        return instance.getMap(INVERTED_INDEX_MAP);
    }

    public IMap<String, DocumentMetadata> getTypedDocMetadataMap() {
        return instance.getMap(DOC_METADATA_MAP);
    }
}