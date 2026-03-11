package com.example.apimonitor;

import org.springframework.data.mongodb.repository.MongoRepository;
import java.util.List;

public interface ApiTargetRepository extends MongoRepository<ApiTarget, String> {
    @org.springframework.data.mongodb.repository.Query("{ 'isActive': true }")
    List<ApiTarget> findByIsActiveTrue();
}
