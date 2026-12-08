package org.example.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

@JsonIgnoreProperties(ignoreUnknown = true)
public record Order(
        Integer id,
        @JsonProperty("user_id") Integer userId,
        @JsonProperty("product_name") String productName,
        Integer quantity,
        @JsonProperty("order_date") Long orderDate
) {}
