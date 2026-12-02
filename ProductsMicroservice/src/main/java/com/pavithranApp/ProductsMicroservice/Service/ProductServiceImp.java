package com.pavithranApp.ProductsMicroservice.Service;

import com.pavithran.core.events.KafkaTopics;
import com.pavithran.core.events.ProductCreatedEvent;
import com.pavithranApp.ProductsMicroservice.Entity.Product;
import com.pavithranApp.ProductsMicroservice.Models.CreateProductRestModel;
import com.pavithranApp.ProductsMicroservice.Repository.ProductRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.UUID;
import java.util.concurrent.CompletableFuture;

@Service
public class ProductServiceImp implements ProductService {

    private final Logger LOGGER = LoggerFactory.getLogger(getClass());

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final ProductRepository productRepository;

    public ProductServiceImp(KafkaTemplate<String, Object> kafkaTemplate, ProductRepository productRepository) {
        this.kafkaTemplate = kafkaTemplate;
        this.productRepository = productRepository;
    }

    // Saves the product, then publishes ProductCreatedEvent asynchronously (the HTTP call doesn't wait for Kafka).
    @Override
    public String createProduct(CreateProductRestModel productRestModel) {
        String productId = UUID.randomUUID().toString();
        productRepository.save(new Product(productId, productRestModel.getTitle(),
                productRestModel.getPrice(), productRestModel.getQuantity()));

        ProductCreatedEvent productCreatedEvent = new ProductCreatedEvent(productId, productRestModel.getTitle(),
                productRestModel.getPrice(), productRestModel.getQuantity());

        CompletableFuture<SendResult<String, Object>> future =
                kafkaTemplate.send(KafkaTopics.PRODUCT_CREATED, productId, productCreatedEvent);
        future.whenComplete((result, exception) -> {
            if (exception != null) {
                LOGGER.error("Failed to publish ProductCreatedEvent for product {}: {}", productId, exception.getMessage());
            } else {
                LOGGER.info("Published ProductCreatedEvent for product {} to {}", productId, result.getRecordMetadata());
            }
        });

        LOGGER.info("Product {} created", productId);
        return productId;
    }

    @Override
    public Product getProduct(String productId) {
        return productRepository.findById(productId).orElse(null);
    }
}