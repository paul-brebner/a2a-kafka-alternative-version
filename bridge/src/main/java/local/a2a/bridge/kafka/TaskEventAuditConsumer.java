package local.a2a.bridge.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;

import java.time.Duration;

/** Fan-out demo: consume {@code a2a.task.events} in a separate consumer group (Part 8). */
public final class TaskEventAuditConsumer {

    private static final ObjectMapper MAPPER = new ObjectMapper().findAndRegisterModules();

    public static void main(String[] args) throws Exception {
        String configPath = args.length > 0 ? args[0] : "kafka.properties.local";
        if (!KafkaPropertiesLoader.exists(configPath)) {
            configPath = args.length > 0 ? args[0] : "kafka.properties";
        }
        BridgeKafkaConfig config = new BridgeKafkaConfig();

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(
                KafkaPropertiesLoader.consumerProps(configPath, "a2a-bridge-audit"))) {
            consumer.subscribe(java.util.List.of(config.getTaskEventsTopic()));
            System.out.println("[audit] consuming " + config.getTaskEventsTopic() + " (group=a2a-bridge-audit)");
            System.out.println("[audit] Ctrl+C to stop.");

            Runtime.getRuntime().addShutdownHook(new Thread(consumer::wakeup));

            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(1000));
                for (ConsumerRecord<String, String> record : records) {
                    printRecord(record);
                }
            }
        }
    }

    private static void printRecord(ConsumerRecord<String, String> record) {
        try {
            TaskEventRecord event = MAPPER.readValue(record.value(), TaskEventRecord.class);
            System.out.println("[audit] task=" + event.getTaskId()
                    + " source=" + event.getSource()
                    + " at=" + event.getReceivedAt());
        } catch (Exception e) {
            System.out.println("[audit] key=" + record.key() + " value=" + record.value());
        }
    }
}
