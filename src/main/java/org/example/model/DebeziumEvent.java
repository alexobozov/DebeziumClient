package org.example.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

@JsonIgnoreProperties(ignoreUnknown = true)
public record DebeziumEvent<T>(Payload<T> payload) {

    @JsonIgnoreProperties(ignoreUnknown = true)
    public record Payload<T>(
            String op,
            T before,
            T after
    ) {
        public String operationName() {
            return switch (op) {
                case "c" -> "INSERT";
                case "u" -> "UPDATE";
                case "d" -> "DELETE";
                case "r" -> "SNAPSHOT";
                default -> "UNKNOWN (" + op + ")";
            };
        }
    }
}
