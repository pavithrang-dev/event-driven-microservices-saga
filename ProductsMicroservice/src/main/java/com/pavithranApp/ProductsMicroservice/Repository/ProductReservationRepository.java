package com.pavithranApp.ProductsMicroservice.Repository;

import com.pavithranApp.ProductsMicroservice.Entity.ProductReservation;
import org.springframework.data.jpa.repository.JpaRepository;

public interface ProductReservationRepository extends JpaRepository<ProductReservation, String> {
}
