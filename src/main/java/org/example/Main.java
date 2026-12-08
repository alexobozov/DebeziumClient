package org.example;

import com.google.inject.Guice;
import com.google.inject.Injector;
import com.google.inject.Key;
import com.google.inject.TypeLiteral;
import com.google.inject.name.Names;
import org.example.config.KafkaModule;
import org.example.consumer.AbstractConsumerTask;
import org.example.model.DebeziumEvent;
import org.example.model.Order;
import org.example.model.User;

import java.util.List;

public class Main {

    public static void main(String[] args) {
        Injector injector = Guice.createInjector(new KafkaModule());

        AbstractConsumerTask<DebeziumEvent<User>> usersTask = injector.getInstance(
                Key.get(new TypeLiteral<>() {}, Names.named("usersConsumer")));
        AbstractConsumerTask<DebeziumEvent<Order>> ordersTask = injector.getInstance(
                Key.get(new TypeLiteral<>() {}, Names.named("ordersConsumer")));

        Thread usersThread = new Thread(usersTask, "users-consumer-thread");
        Thread ordersThread = new Thread(ordersTask, "orders-consumer-thread");

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            usersTask.shutdown();
            ordersTask.shutdown();
            for (Thread thread : List.of(usersThread, ordersThread)) {
                try {
                    thread.join();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        }));

        usersThread.start();
        ordersThread.start();
    }
}
