package local.a2a.bridge.kafka;

import com.fasterxml.jackson.annotation.JsonInclude;

/** Normalized task lifecycle event written to Kafka (Part 8). */
@JsonInclude(JsonInclude.Include.NON_NULL)
public class TaskEventRecord {

    public static final String SOURCE_PUSH_WEBHOOK = "push-webhook";

    private String taskId;
    private String contextId;
    private String source;
    private String receivedAt;
    private String payload;

    public String getTaskId() { return taskId; }
    public void setTaskId(String taskId) { this.taskId = taskId; }
    public String getContextId() { return contextId; }
    public void setContextId(String contextId) { this.contextId = contextId; }
    public String getSource() { return source; }
    public void setSource(String source) { this.source = source; }
    public String getReceivedAt() { return receivedAt; }
    public void setReceivedAt(String receivedAt) { this.receivedAt = receivedAt; }
    public String getPayload() { return payload; }
    public void setPayload(String payload) { this.payload = payload; }

    public static TaskEventRecord fromWebhook(String body, String receivedAt) {
        TaskEventRecord record = new TaskEventRecord();
        record.setSource(SOURCE_PUSH_WEBHOOK);
        record.setReceivedAt(receivedAt);
        record.setPayload(body);
        record.setTaskId(extractJsonString(body, "taskId"));
        record.setContextId(extractJsonString(body, "contextId"));
        return record;
    }

    static String extractJsonString(String json, String field) {
        if (json == null) {
            return null;
        }
        String marker = "\"" + field + "\":\"";
        int start = json.indexOf(marker);
        if (start < 0) {
            return null;
        }
        start += marker.length();
        int end = json.indexOf('"', start);
        return end > start ? json.substring(start, end) : null;
    }
}
