package com.pavithranApp.ProductsMicroservice.Service;

import com.pavithranApp.ProductsMicroservice.Entity.Product;
import com.pavithranApp.ProductsMicroservice.Models.CreateProductRestModel;

public interface ProductService {
    String createProduct(CreateProductRestModel productRestModel);
    Product getProduct(String productId);
}
