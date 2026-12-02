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

//So this service annotation, it will mark this class as a special spring component, indicating that
//this class contains business logic.
//It will also allow Spring Framework to discover this class at the time when our application starts up.
//Create a new instance of this class and add it to Spring Application Context.
//And once the object of this class is in spring application context, we can use spring Dependency injection
//and inject it into other classes.
@Service
public class ProductServiceImp implements ProductService{
//Now the business logic that we will write in the create product method will persist product details
//
//into a database and then will publish product created event into Kafka topic.
//
//And if all is good, this method will return product id as return value.
    KafkaTemplate<String,Object> kafkaTemplate;
    ProductRepository productRepository;
    private final Logger LOGGER =LoggerFactory.getLogger(this.getClass());
    public ProductServiceImp(KafkaTemplate<String,Object> kafkaTemplate, ProductRepository productRepository){
        this.kafkaTemplate = kafkaTemplate;
        this.productRepository = productRepository;
    }
    @Override
    public String createProduct(CreateProductRestModel productRestModel) {
        String productId = UUID.randomUUID().toString();
        productRepository.save(new Product(productId, productRestModel.getTitle(), productRestModel.getPrice(), productRestModel.getQuantity()));
        ProductCreatedEvent productCreatedEvent = new ProductCreatedEvent(productId,productRestModel.getTitle(),productRestModel.getPrice(),productRestModel.getQuantity());
       CompletableFuture<SendResult<String,Object>> future=kafkaTemplate.send(KafkaTopics.PRODUCT_CREATED,productId,productCreatedEvent);
       future.whenComplete((result,exception)->{
           if(exception != null){
               LOGGER.error("**********Failed to send message: "+exception.getMessage());}
           else
               LOGGER.info("***********Message sent successfully: "+result.getRecordMetadata());

       });
       LOGGER.info("******************Returning product id*******");

        return productId;
    }

    @Override
    public Product getProduct(String productId) {
        return productRepository.findById(productId).orElse(null);
    }
}
