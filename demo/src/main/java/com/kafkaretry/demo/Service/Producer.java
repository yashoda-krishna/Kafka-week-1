package com.kafkaretry.demo.Service;




import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.util.concurrent.atomic.AtomicInteger;

    @Service
    public class Producer {

        private static final String TOPIC = "Pallavi";
        private final KafkaTemplate<String, String> kafkaTemplate;
        private final AtomicInteger producerFailureCount = new AtomicInteger(0);

        @Autowired
        private ShutdownManager shutdownManager;

        @Autowired
        public Producer(KafkaTemplate<String, String> kafkaTemplate) {
            this.kafkaTemplate = kafkaTemplate;
        }

        public int getFailureCount() {
            return producerFailureCount.get();
        }

        public void resetFailureCount() {
            producerFailureCount.set(0);
        }

        public void sendMessageToTopic(String message) {
            try {
                kafkaTemplate.send(TOPIC, message);
                kafkaTemplate.flush();
                resetFailureCount();
                System.out.println("Producer sent message: " + message);
            } catch (Exception e) {
                int count = producerFailureCount.incrementAndGet();
                System.err.println("Producer failed (" + count + "): " + e.getMessage());
            }
        }

        @Scheduled(fixedRate = 5000)
        public void sendHealthCheck() {
            sendMessageToTopic("health_check");
        }
    }
