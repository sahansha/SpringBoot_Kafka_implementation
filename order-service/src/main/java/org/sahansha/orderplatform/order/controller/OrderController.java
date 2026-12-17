package org.sahansha.orderplatform.order.controller;

import org.apache.kafka.common.protocol.types.Field;
import org.sahansha.orderplatform.common.OrderCreated;
import org.sahansha.orderplatform.common.Topics;
import org.sahansha.orderplatform.order.dto.CreateOrderRequest;
import org.sahansha.orderplatform.order.service.OrderProducer;
import org.sahansha.orderplatform.order.service.OrderService;
import org.sahansha.orderplatform.order.service.RawProducer;
import org.springframework.web.bind.annotation.*;

import java.math.BigDecimal;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ExecutionException;

@RestController
@RequestMapping("/orders")
public class OrderController {

    private final OrderService orderService;
    private final RawProducer rawProducer;
    private final OrderProducer producer;

    public OrderController(OrderService orderService, RawProducer rawProducer,OrderProducer producer) {
        this.orderService = orderService;
        this.rawProducer = rawProducer;
        this.producer=producer;
    }

    @PostMapping
    public Map<String, Object> create(@RequestBody CreateOrderRequest req
            , @RequestParam(defaultValue = "true") boolean useKey) throws ExecutionException, InterruptedException {
        return orderService.create(req,useKey);
    }

    @PostMapping("/bulk")
    public Map<String, Object> bulk(@RequestParam(defaultValue = "100") int count,
                                    @RequestParam(defaultValue = "5") int customers,
                                    @RequestParam(defaultValue = "true") boolean useKey) throws Exception {
        return orderService.bulk(count,customers,useKey);
    }


    /**
     * Continuous load so we can start/stop consumers and watch rebalancing.
     * e.g. POST /orders/stream?perSecond=5&seconds=300&customers=10
     * Returns immediately; sends happen on a background thread.
     */
    @PostMapping("/stream")
    public Map<String, Object> stream(@RequestParam(defaultValue = "5") int perSecond,
                                      @RequestParam(defaultValue = "120") int seconds,
                                      @RequestParam(defaultValue = "10") int customers) {
        return orderService.stream(perSecond, seconds, customers);
    }


    /**
     * Valid JSON order with a special productId that makes the consumers misbehave:
     *   FAIL    -> always throws (retryable error) -> ends in the dead-letter topic
     *   FLAKY   -> fails the first 2 attempts, then succeeds
     *   INVALID -> throws a NON-retryable error -> straight to the dead-letter topic
     *   CRASH   -> (inventory only, needs --inventory.crash-simulation-enabled=true) JVM dies after
     *              processing but BEFORE the offset is acknowledged -> redelivery after restart
     */


    @PostMapping("/special")
    public Map<String, Object> special(@RequestParam String productId,
                                       @RequestParam(defaultValue = "customer-1") String customerId) throws Exception {
        OrderCreated order =orderService.toOrder(customerId, productId, 1, BigDecimal.TEN);
        var meta = producer.send(customerId, order).get().getRecordMetadata();
        return Map.of("orderId", order.orderId(), "productId", productId,
                "partition", meta.partition(), "offset", meta.offset());
    }

    /** Sends the SAME order (same orderId) twice: what a producer retry or an upstream bug can cause. */
    @PostMapping("/duplicate")
    public Map<String, Object> duplicate(@RequestParam(defaultValue = "product-1") String productId,
                                         @RequestParam(defaultValue = "customer-1") String customerId) throws Exception {
        OrderCreated order =orderService.toOrder(customerId, productId, 5, BigDecimal.TEN);
        producer.send(customerId, order).get();
        producer.send(customerId, order).get();
        return Map.of("orderId", order.orderId(), "sentTimes", 2);
    }

    /** Publishes a malformed (non-JSON) payload: the classic poison pill. */
    @PostMapping("/bad-json")
    public Map<String, Object> badJson() throws Exception {
        var meta = rawProducer.send(Topics.ORDERS_CREATED, "poison", "{this is not valid json")
                .get().getRecordMetadata();
        return Map.of("sent", "malformed payload", "partition", meta.partition(), "offset", meta.offset());
    }


}
