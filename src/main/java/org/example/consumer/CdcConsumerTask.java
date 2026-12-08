package org.example.consumer;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.example.model.DebeziumEvent;

public class CdcConsumerTask<T> extends AbstractConsumerTask<DebeziumEvent<T>> {

    public CdcConsumerTask(String consumerName,
                           KafkaConsumer<String, DebeziumEvent<T>> consumer,
                           String topic) {
        super(consumerName, consumer, topic);
    }

    @Override
    protected void processRecords(ConsumerRecords<String, DebeziumEvent<T>> records) {
        for (ConsumerRecord<String, DebeziumEvent<T>> record : records) {
            DebeziumEvent<T> event = record.value();
            if (event == null || event.payload() == null) {
                continue;
            }
            var payload = event.payload();
            log.info("[{}] offset={} | op={} | before={} -> after={}",
                    consumerName, record.offset(), payload.operationName(), payload.before(), payload.after());
        }
    }
}
