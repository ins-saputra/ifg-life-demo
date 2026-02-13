package com.demo.ifglife.dto;

import lombok.Getter;
import lombok.Setter;

@Getter
@Setter
public class CheckoutRequest {
    private String rawPayload;
    private String result;
}
