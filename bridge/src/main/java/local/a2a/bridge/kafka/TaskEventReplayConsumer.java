package local.a2a.bridge.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;

import java.time.Duration;
import java.util.Properties;
import java.util.UUID;

/** Replay demo: read task events from earliest offset with a fresh consumer group (Part 8). */
public final class TaskEventReplayConsumer {

    private static final ObjectMapper MAPPER = new ObjectMapper().findAndRegisterModules();

    public static void main(String[] args) throws Exception {
        String configPath = args.length > 0 ? args[0] : "kafka.properties.local";
        if (!KafkaPropertiesLoader.exists(configPath)) {
            configPath = "kafka.properties";
        }
        int idleSeconds = args.length > 1 ? Integer.parseInt(args[1]) : 15;
        BridgeKafkaConfig config = new BridgeKafkaConfig();
        String groupId = "a2a-bridge-replay-" + UUID.randomUUID().toString().substring(0, 8);

        Properties consumerProps = KafkaPropertiesLoader.consumerProps(configPath, groupId);
        consumerProps.setProperty("auto.offset.reset", "earliest");

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerProps)) {
            consumer.subscribe(java.util.List.of(config.getTaskEventsTopic()));
            System.out.println("[replay] group=" + groupId + " topic=" + config.getTaskEventsTopic()
                    + " from earliest; listening " + idleSeconds + "s then exit.");

            long deadline = System.currentTimeMillis() + idleSeconds * 1000L;
            while (System.currentTimeMillis() < deadline) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
                for (ConsumerRecord<String, String> record : records) {
                    try {
                        TaskEventRecord event = MAPPER.readValue(record.value(), TaskEventRecord.class);
                        System.out.println("[replay] task=" + event.getTaskId() + " at=" + event.getReceivedAt());
                    } catch (Exception e) {
                        System.out.println("[replay] key=" + record.key());
                    }
                }
            }
            System.out.println("[replay] done.");
        }
    }
}
