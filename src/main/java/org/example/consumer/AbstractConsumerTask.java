package org.example.consumer;

import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.errors.WakeupException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Collections;
import java.util.concurrent.atomic.AtomicBoolean;

public abstract class AbstractConsumerTask<T> implements Runnable {

    protected final Logger log = LoggerFactory.getLogger(getClass());

    protected final String consumerName;
    protected final KafkaConsumer<String, T> consumer;
    private final String topic;
    private final AtomicBoolean running = new AtomicBoolean(true);

    protected AbstractConsumerTask(String consumerName,
                                   KafkaConsumer<String, T> consumer,
                                   String topic) {
        this.consumerName = consumerName;
        this.consumer = consumer;
        this.topic = topic;
    }

    @Override
    public void run() {
        try {
            // Подписываемся на топик
            consumer.subscribe(Collections.singletonList(topic));
            log.info("[{}] Консьюмер подписан на топик '{}'", consumerName, topic);

            while (running.get()) {
                try {
                    // Опрашиваем брокер. Ждём ответа в течение 500 мс
                    ConsumerRecords<String, T> records = consumer.poll(Duration.ofMillis(500));
                    if (!records.isEmpty()) {
                        // Если за это время пришло хотя бы одно сообщение, обрабатываем их
                        processRecords(records);
                    }
                } catch (WakeupException e) {
                    throw e;
                } catch (Exception e) {
                    // При возникновении ошибки приложение не будет остановлено, будет записан лог
                    log.error("[{}] Произошла ошибка при получении или обработке сообщений: {}",
                            consumerName, e.getMessage(), e);
                }
            }
        } catch (WakeupException e) {
            if (running.get()) {
                log.error("[{}] Произошла ошибка", consumerName, e);
                throw e;
            }
        } finally {
            consumer.close();
            log.info("[{}] Консьюмер остановлен", consumerName);
        }
    }

    protected abstract void processRecords(ConsumerRecords<String, T> records);

    public void shutdown() {
        running.set(false);
        consumer.wakeup();
    }
}
