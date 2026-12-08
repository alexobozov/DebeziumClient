package org.example.serde;

import com.fasterxml.jackson.databind.JavaType;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.common.serialization.Deserializer;
import org.example.model.DebeziumEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class DebeziumDeserializer<T> implements Deserializer<DebeziumEvent<T>> {

    private static final Logger log = LoggerFactory.getLogger(DebeziumDeserializer.class);
    private final ObjectMapper objectMapper = new ObjectMapper();
    private final JavaType targetType;

    public DebeziumDeserializer(Class<T> entityClass) {
        this.targetType = objectMapper.getTypeFactory()
                .constructParametricType(DebeziumEvent.class, entityClass);
    }

    @Override
    public DebeziumEvent<T> deserialize(String topic, byte[] data) {
        if (data == null || data.length == 0) {
            return null; // Tombstone-сообщение от Debezium при DELETE
        }
        try {
            return objectMapper.readValue(data, targetType);
        } catch (Exception e) {
            log.error("Ошибка десериализации события из топика '{}': {}", topic, e.getMessage(), e);
            return null;
        }
    }
}
