package com.demo.ifglife.service;

import com.demo.ifglife.dto.CheckoutRequest;
import com.demo.ifglife.entity.Transaction;
import com.jayway.jsonpath.JsonPath;
import lombok.extern.slf4j.Slf4j;
import org.eclipse.microprofile.config.inject.ConfigProperty;
import org.eclipse.microprofile.reactive.messaging.Channel;
import org.eclipse.microprofile.reactive.messaging.Emitter;

import javax.enterprise.context.ApplicationScoped;
import javax.inject.Inject;
import javax.transaction.Transactional;
import java.math.BigDecimal;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;

@ApplicationScoped
@Slf4j
public class TransactionService {

    private final Emitter<String> kafkaEmitter;
    private static final Set<String> ALLOWED_STATUS = Set.of("SUCCESS", "FAILED", "PENDING");

    @ConfigProperty(name = "mapping.path.data")
    String aliasedPath;

    public TransactionService() {
        this.kafkaEmitter = null;
    }

    @Inject
    public TransactionService(@Channel("process-out") Emitter<String> kafkaEmitter) {
        this.kafkaEmitter = kafkaEmitter;
    }

    public String processAndSave(String msg) {
        log.info("Start processAndSave");
        try {
            //eksekusi simpan database di method terpisah
            Transaction transaction = saveToDb(msg);

            if (transaction == null) {
                return "Failed to process: Data invalid or empty";
            }

            //kirim ke Kafka setelah transaksi DB selesai
            String resultMsg = String.format(
                    "{\"id\":%s, \"product\":\"%s\", \"status\":\"%s\", \"category\":\"%s\"}",
                    transaction.id,
                    transaction.getProductName(),
                    transaction.getStatus(),
                    transaction.getCategory()
            );

            kafkaEmitter.send(resultMsg);// kirim hasil data yg di manipulasi ke topic 'process-orders' pake emitter
            log.info("Success kirim kembali ke Kafka: processed-orders");

            return "Processed: " + transaction.getProductName() + " with status " + transaction.getStatus();

        } catch (Exception e) {
            log.error("Gagal processAndSave", e);
            return "ERROR: " + e.getMessage();
        }
    }

    @Transactional
    protected Transaction saveToDb(String msg) {
        // dynamic transformasi
        String rootPath = aliasedPath.substring(0, aliasedPath.indexOf("{"));
        String mappingContent = aliasedPath.substring(aliasedPath.indexOf("{") + 1, aliasedPath.indexOf("}"));

        Map<String, Object> rootObject = JsonPath.read(msg, rootPath);
        Map<String, Object> data = new HashMap<>();
        String[] pairs = mappingContent.split(",");

        //memanipulasi struktur data dari mentah ke Map terstruktur
        for (String pair : pairs) {
            String[] kv = pair.split(":");
            String alias = kv[0].trim();
            String jsonPath = kv[1].trim();
            Object value = JsonPath.read(rootObject, jsonPath);
            data.put(alias, value);
        }

        if (data.isEmpty()) return null;

        String productName = data.get("productName").toString();
        String msisn       = data.get("msisdn").toString();
        BigDecimal price   = new BigDecimal(data.get("price").toString());
        int quantity       = Integer.parseInt(data.get("quantity").toString());
        String status      = data.get("status").toString().toUpperCase();

        if (!ALLOWED_STATUS.contains(status)) {
            log.warn("Status [{}] tidak dalam daftar allowed status", status);
            return null;
        }

        Transaction transaction = new Transaction();
        transaction.setProductName(productName);
        transaction.setMsisdn(msisn);
        transaction.setPrice(price);
        transaction.setQty(quantity);
        transaction.setStatus(status);

        //manipulasi perkalian antara harga dan qty
        BigDecimal total = price.multiply(new BigDecimal(quantity));
        transaction.setTotalAmount(total);

        // manipulasi kategori berdasarkan nilai totalAmount
        if ("SUCCESS".equals(status)) {
            transaction.setCategory(total.compareTo(new BigDecimal("10000000")) > 0 ? "PRIORITAS_GOLD" : "REGULAR_PREPAID");
        } else {
            transaction.setCategory("UNCLASSIFIED");
        }

        transaction.persist(); // save db
        return transaction;
    }

    public CheckoutRequest handleCheckout(CheckoutRequest request) {
        log.info("BPMN task: Processing checkout for payload");
        String hasil = this.processAndSave(request.getRawPayload());
        request.setResult(hasil);
        return request;
    }
}