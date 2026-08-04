package local.a2a.bridge.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Closeable;
import java.io.IOException;
import java.time.Instant;
import java.util.Properties;
import java.util.UUID;

/** Publishes push-webhook payloads to the Part 8 task-events topic. */
public final class TaskEventPublisher implements Closeable {

    private static final Logger log = LoggerFactory.getLogger(TaskEventPublisher.class);
    private static final ObjectMapper MAPPER = new ObjectMapper().findAndRegisterModules();

    private final KafkaProducer<String, String> producer;
    private final BridgeKafkaConfig config;

    public TaskEventPublisher(KafkaProducer<String, String> producer, BridgeKafkaConfig config) {
        this.producer = producer;
        this.config = config;
    }

    public static TaskEventPublisher fromProperties(String configPath) throws IOException {
        Properties props = KafkaPropertiesLoader.producerProps(configPath);
        String topicOverride = props.getProperty("a2a.task.events.topic");
        BridgeKafkaConfig config = topicOverride != null && !topicOverride.isBlank()
                ? new BridgeKafkaConfig(topicOverride)
                : new BridgeKafkaConfig();
        props.remove("a2a.task.events.topic");
        KafkaProducer<String, String> producer = new KafkaProducer<>(props);
        return new TaskEventPublisher(producer, config);
    }

    public void publishWebhookPayload(String body) {
        String receivedAt = Instant.now().toString();
        TaskEventRecord record = TaskEventRecord.fromWebhook(body, receivedAt);
        String key = record.getTaskId() != null ? record.getTaskId() : "unknown-" + UUID.randomUUID();
        try {
            String value = MAPPER.writeValueAsString(record);
            producer.send(new ProducerRecord<>(config.getTaskEventsTopic(), key, value), (meta, ex) -> {
                if (ex != null) {
                    log.warn("Kafka publish failed for taskId={}: {}", key, ex.getMessage());
                }
            });
            producer.flush();
            System.out.println("[kafka] published task event key=" + key + " topic=" + config.getTaskEventsTopic());
        } catch (Exception e) {
            log.warn("Failed to serialize/publish task event", e);
        }
    }

    @Override
    public void close() {
        producer.flush();
        producer.close();
    }
}
