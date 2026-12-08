package org.example.config;

import com.google.inject.AbstractModule;
import com.google.inject.Provides;
import com.google.inject.Singleton;
import com.google.inject.name.Named;
import com.google.inject.name.Names;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.example.consumer.AbstractConsumerTask;
import org.example.consumer.CdcConsumerTask;
import org.example.model.DebeziumEvent;
import org.example.model.Order;
import org.example.model.User;
import org.example.serde.DebeziumDeserializer;

import java.io.IOException;
import java.io.InputStream;
import java.util.Map;
import java.util.Properties;

public class KafkaModule extends AbstractModule {

    private final Properties appProperties = new Properties();

    public KafkaModule() {
        try (InputStream input = getClass().getClassLoader().getResourceAsStream("application.properties")) {
            if (input != null) {
                appProperties.load(input);
            }
        } catch (IOException e) {
            throw new RuntimeException("Ошибка при чтении application.properties", e);
        }

        for (Map.Entry<String, String> env : System.getenv().entrySet()) {
            String key = env.getKey();
            if (key.startsWith("KAFKA_")) {
                String propertyKey = key.toLowerCase().replace('_', '.');
                appProperties.setProperty(propertyKey, env.getValue());
            }
        }
    }

    @Override
    protected void configure() {
        Names.bindProperties(binder(), appProperties);
    }

    @Provides
    @Singleton
    @Named("usersConsumer")
    public AbstractConsumerTask<DebeziumEvent<User>> usersConsumer(
            @Named("kafka.users.topic") String topic,
            @Named("kafka.users.group.id") String groupId) {
        Properties props = extractPropertiesByPrefix("kafka.common.");
        props.putAll(extractPropertiesByPrefix("kafka.consumer.common."));
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);

        KafkaConsumer<String, DebeziumEvent<User>> consumer = new KafkaConsumer<>(
                props,
                new StringDeserializer(),
                new DebeziumDeserializer<>(User.class)
        );
        return new CdcConsumerTask<>("UsersConsumer", consumer, topic);
    }

    @Provides
    @Singleton
    @Named("ordersConsumer")
    public AbstractConsumerTask<DebeziumEvent<Order>> ordersConsumer(
            @Named("kafka.orders.topic") String topic,
            @Named("kafka.orders.group.id") String groupId) {
        Properties props = extractPropertiesByPrefix("kafka.common.");
        props.putAll(extractPropertiesByPrefix("kafka.consumer.common."));
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);

        KafkaConsumer<String, DebeziumEvent<Order>> consumer = new KafkaConsumer<>(
                props,
                new StringDeserializer(),
                new DebeziumDeserializer<>(Order.class)
        );
        return new CdcConsumerTask<>("OrdersConsumer", consumer, topic);
    }

    private Properties extractPropertiesByPrefix(String prefix) {
        Properties result = new Properties();
        for (String key : appProperties.stringPropertyNames()) {
            if (key.startsWith(prefix)) {
                result.put(key.substring(prefix.length()), appProperties.getProperty(key));
            }
        }
        return result;
    }
}
