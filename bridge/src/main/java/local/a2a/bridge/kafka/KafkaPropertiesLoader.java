package local.a2a.bridge.kafka;

import java.io.FileReader;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;

public final class KafkaPropertiesLoader {

    private KafkaPropertiesLoader() {}

    public static boolean exists(String configPath) {
        return configPath != null && Files.isRegularFile(Path.of(configPath));
    }

    public static Properties loadFile(String configPath) throws IOException {
        Properties props = new Properties();
        try (FileReader reader = new FileReader(configPath)) {
            props.load(reader);
        }
        return props;
    }

    public static Properties producerProps(String configPath) throws IOException {
        Properties props = loadFile(configPath);
        BridgeKafkaConfig.baseProducerProps().forEach(props::putIfAbsent);
        return props;
    }

    public static Properties consumerProps(String configPath, String groupId) throws IOException {
        Properties props = loadFile(configPath);
        props.remove("key.serializer");
        props.remove("value.serializer");
        BridgeKafkaConfig.baseConsumerProps(groupId).forEach(props::putIfAbsent);
        return props;
    }
}
