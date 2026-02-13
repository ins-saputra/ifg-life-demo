package com.demo.ifglife.listener;

import com.demo.ifglife.service.TransactionService;
import io.smallrye.common.annotation.Blocking;
import lombok.extern.slf4j.Slf4j;
import org.eclipse.microprofile.reactive.messaging.Incoming;

import javax.enterprise.context.ApplicationScoped;

@ApplicationScoped
@Slf4j
public class TransactionListener {

    private final TransactionService transactionService;

    public TransactionListener(TransactionService transactionService) {
        this.transactionService = transactionService;
    }

    @Incoming("orders-in") // menerima data dari Kafka topic
    @Blocking
    public void process(String msg) {
        log.info("Kafka Message Received: [{}]", msg);
        transactionService.processAndSave(msg);
    }
}
