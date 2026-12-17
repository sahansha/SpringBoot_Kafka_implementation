package org.sahansha.orderplatform.inventory.service;

import org.sahansha.orderplatform.common.OrderCreated;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * The "business logic" with simulated failures. State is in memory ONLY to keep the demo simple.
 * In a real service the stock update and the "already processed" marker would be written in the
 * same database transaction (e.g. a unique constraint on orderId).
 */
@Service
public class InventoryService {

    private static final Logger log = LoggerFactory.getLogger(InventoryService.class);

    private final boolean dedupeEnabled;
    private final Set<String> processedOrderIds = ConcurrentHashMap.newKeySet();
    private final Map<String, AtomicInteger> attemptsByOrder = new ConcurrentHashMap<>();
    private final Map<String, AtomicInteger> stock = new ConcurrentHashMap<>();

    public InventoryService(@Value("${inventory.dedupe-enabled:true}") boolean dedupeEnabled) {
        this.dedupeEnabled = dedupeEnabled;
    }

    public void reserve(OrderCreated order) {
        switch (order.productId()) {
            case "FAIL" ->
                    throw new IllegalStateException("Simulated downstream failure for order " + order.orderId());
            case "INVALID" ->
                    throw new IllegalArgumentException("Invalid order " + order.orderId() + " (not retryable)");
            case "FLAKY" -> {
                int attempt = attemptsByOrder
                        .computeIfAbsent(order.orderId(), k -> new AtomicInteger()).incrementAndGet();
                if (attempt <= 2) {
                    throw new IllegalStateException("Flaky failure, attempt " + attempt + " for order " + order.orderId());
                }
            }
            default -> {
            }
        }

        if (dedupeEnabled && !processedOrderIds.add(order.orderId())) {
            log.warn("Duplicate order {} detected, skipping (idempotent consumer)", order.orderId());
            return;
        }

        int left = stock.computeIfAbsent(order.productId(), k -> new AtomicInteger(1000))
                .addAndGet(order.quantity());
        log.info("Reserved {} x {} for order {} -> stock left {}",
                order.quantity(), order.productId(), order.orderId(), left);
    }
}
