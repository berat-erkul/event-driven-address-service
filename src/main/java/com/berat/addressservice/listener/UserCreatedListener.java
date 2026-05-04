package com.berat.addressservice.listener;

import com.berat.addressservice.event.UserCreatedEvent;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

@Component
@Slf4j
public class UserCreatedListener {

    @KafkaListener(topics = "${app.kafka.topics.user-created}")
    public void onUserCreated(ConsumerRecord<String, UserCreatedEvent> record, Acknowledgment ack) {
        UserCreatedEvent event = record.value();

        try {
            log.info("[ADDR] received → partition={} offset={} key={} userId={}",
                    record.partition(), record.offset(), record.key(), event.userId());

            createDefaultAddress(event);

            ack.acknowledge();
        } catch (Exception e) {
            log.error("[ADDR] handler failed for offset={}: {}", record.offset(), e.getMessage(), e);
            throw e;
        }
    }

    private void createDefaultAddress(UserCreatedEvent event) {
        // Gerçek implementasyonda DB'ye default adres kaydı atılır.
        log.info("[ADDR] 🏠 Default address row created for userId={}", event.userId());
    }
}
