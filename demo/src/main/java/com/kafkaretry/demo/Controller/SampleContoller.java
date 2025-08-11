package com.kafkaretry.demo.Controller;




import com.kafkaretry.demo.Service.Consumer;
import com.kafkaretry.demo.Service.Producer;
import com.kafkaretry.demo.Service.ShutdownManager;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/basic")
public class SampleContoller {


    private static final int MAX_RETRIES = 5;
        private static final long MAX_CONSUMER_DELAY_MS = 15000;

        @Autowired
        private Producer producer;

        @Autowired
        private Consumer consumer;

        @Autowired
        private ShutdownManager shutdownManager;
         @GetMapping
        @Scheduled(fixedRate = 10000)
        public void monitorHealth() {
            boolean consumerTimedOut = (System.currentTimeMillis() - consumer.getLastReceivedTimestamp()) > MAX_CONSUMER_DELAY_MS;
            if (consumerTimedOut) {
                consumer.getFailureCount(); // Keep track by allowing listener to increase it.
            }

            int producerFailures = producer.getFailureCount();
            int consumerFailures = consumer.getFailureCount();

            System.out.println("Health check -> Producer failures: " + producerFailures + ", Consumer failures: " + consumerFailures);

            if (producerFailures >= MAX_RETRIES || consumerFailures >= MAX_RETRIES) {
                System.err.println("Producer or Consumer failed 5 times. Shutting down...");
                shutdownManager.shutdownApp();
            }
        }
    }



