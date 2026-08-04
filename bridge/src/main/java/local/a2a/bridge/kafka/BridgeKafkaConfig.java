package local.a2a.bridge.kafka;

import java.util.Properties;

/** Kafka settings for Part 8 — Atomic Timekeeper (event backbone behind push webhook). */
public final class BridgeKafkaConfig {

    public static final String DEFAULT_TASK_EVENTS_TOPIC = "a2a.task.events";

    private final String taskEventsTopic;

    public BridgeKafkaConfig() {
        this(DEFAULT_TASK_EVENTS_TOPIC);
    }

    public BridgeKafkaConfig(String taskEventsTopic) {
        this.taskEventsTopic = taskEventsTopic == null || taskEventsTopic.isBlank()
                ? DEFAULT_TASK_EVENTS_TOPIC
                : taskEventsTopic;
    }

    public String getTaskEventsTopic() {
        return taskEventsTopic;
    }

    public static Properties baseProducerProps() {
        Properties p = new Properties();
        p.setProperty("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        p.setProperty("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        p.setProperty("acks", "1");
        return p;
    }

    public static Properties baseConsumerProps(String groupId) {
        Properties p = new Properties();
        p.setProperty("group.id", groupId);
        p.setProperty("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        p.setProperty("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        p.setProperty("auto.offset.reset", "latest");
        return p;
    }
}
