package com.pavithranApp.ProductsMicroservice.Repository;

import com.pavithranApp.ProductsMicroservice.Entity.Product;
import org.springframework.data.jpa.repository.JpaRepository;

public interface ProductRepository extends JpaRepository<Product, String> {
}
