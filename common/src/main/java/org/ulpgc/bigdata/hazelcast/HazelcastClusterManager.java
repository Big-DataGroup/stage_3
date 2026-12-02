package org.ulpgc.bigdata.hazelcast;

import com.hazelcast.config.ClasspathXmlConfig;
import com.hazelcast.config.Config;
import com.hazelcast.config.FileSystemXmlConfig;
import com.hazelcast.core.Hazelcast;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.IMap;

import java.io.File;
import java.io.FileNotFoundException;

public class HazelcastClusterManager {

    public static final String INVERTED_INDEX_MAP = "distributed-inverted-index";
    public static final String DOC_METADATA_MAP = "distributed-doc-metadata";

    private final HazelcastInstance instance;

    public HazelcastClusterManager(String configPath) throws FileNotFoundException {
        Config config;
        File externalConfig = (configPath != null && !configPath.isBlank()) ? new File(configPath) : null;

        if (externalConfig != null && externalConfig.exists()) {
            config = new FileSystemXmlConfig(externalConfig);
        } else {
            config = new ClasspathXmlConfig("hazelcast.xml");
        }

        this.instance = Hazelcast.newHazelcastInstance(config);
        Runtime.getRuntime().addShutdownHook(new Thread(this::shutdown));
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
}