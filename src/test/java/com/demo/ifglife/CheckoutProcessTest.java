package com.demo.ifglife;

import com.demo.ifglife.dto.CheckoutRequest;
import io.quarkus.test.junit.QuarkusTest;
import org.junit.jupiter.api.Test;
import org.kie.kogito.process.Process;
import org.kie.kogito.process.ProcessInstance;
import javax.inject.Inject;

import static org.junit.jupiter.api.Assertions.assertEquals;

@QuarkusTest
public class CheckoutProcessTest {

    @Inject
    Process<CheckoutRequest> checkout_process;

    @Test
    void testCheckoutProcessFlow() {
        CheckoutRequest request = new CheckoutRequest();
        request.setRawPayload("""
                {
                 "msgData": { 
                    "product_name": "Kogito Marketplace Item", 
                    "msisdn": "08123456789", "price": 200000, 
                    "quantity": 2, 
                    "status": "SUCCESS" 
                    } 
                 } 
                """);

        ProcessInstance<CheckoutRequest> instance =
                checkout_process.createInstance(request);

        instance.start();

        assertEquals(ProcessInstance.STATE_COMPLETED, instance.status());
    }
}
