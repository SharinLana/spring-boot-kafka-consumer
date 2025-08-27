package org.example.kafkademoconsumer.repository;

import org.example.kafkademoconsumer.models.ProcessedEventEntity;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

@Repository // optional because we are extending the class with
// JpaRepository, so Spring Boot will automatically detect it. But better to
// be explicit
public interface ProcessedEventRepository extends JpaRepository<ProcessedEventEntity, Long> {
    ProcessedEventEntity findByMessageId(String messageId);
}
