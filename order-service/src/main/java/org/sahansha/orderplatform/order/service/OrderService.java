package org.sahansha.orderplatform.order.service;

import org.apache.kafka.common.protocol.types.Field;
import org.sahansha.orderplatform.common.OrderCreated;
import org.sahansha.orderplatform.order.dto.CreateOrderRequest;
import org.springframework.stereotype.Service;
import org.springframework.web.bind.annotation.RequestParam;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ThreadLocalRandom;

@Service
public class OrderService {

    private final OrderProducer orderProducer;

    public OrderService(OrderProducer orderProducer) {
        this.orderProducer = orderProducer;
    }

    public Map<String,Object> create(CreateOrderRequest req,boolean useKey) throws ExecutionException, InterruptedException {
        OrderCreated order=toOrder(req.customerId(), req.productId(), req.quantity(), req.amount());
        var meta=orderProducer.send(useKey? order.customerId() : null,order).get().getRecordMetadata();
        return Map.of("orderId",order.orderId(),
                "partition",meta.partition(),
                "offset",meta.offset());
    }

    public Map<String, Object> bulk( int count,
                                    int customers,
                                     boolean useKey) throws Exception {
        Map<Integer, Integer> perPartition = new java.util.TreeMap<>();
        List<CompletableFuture<?>> futures = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            String customerId = "customer-" + (i % Math.max(customers, 1));
            OrderCreated order = toOrder(customerId, "product-" + ThreadLocalRandom.current().nextInt(1, 10),
                    ThreadLocalRandom.current().nextInt(1, 5), BigDecimal.valueOf(ThreadLocalRandom.current().nextInt(10, 500)));
            futures.add(orderProducer.send(useKey ? customerId : null, order)
                    .thenAccept(r -> {
                        synchronized (perPartition) {
                            perPartition.merge(r.getRecordMetadata().partition(), 1, Integer::sum);
                        }
                    }));
        }
        for (var f : futures) {
            f.get();
        }
        return Map.of("sent", count, "useKey", useKey, "perPartition", perPartition);
    }

    public Map<String, Object> stream( int perSecond,
                                       int seconds,
                                       int customers) {
        int total = perSecond * seconds;
        long sleepMs = Math.max(1000L / Math.max(perSecond, 1), 1);
        Thread t = new Thread(() -> {
            for (int i = 0; i < total; i++) {
                String customerId = "customer-" + (i % Math.max(customers, 1));
                orderProducer.send(customerId, toOrder(customerId, "product-" + (i % 9 + 1), 1, BigDecimal.TEN));
                try {
                    Thread.sleep(sleepMs);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }, "order-stream");
        t.setDaemon(true);
        t.start();
        return Map.of("started", true, "totalMessages", total, "perSecond", perSecond);
    }


    private OrderCreated toOrder(String customerId, String productId, int quantity, BigDecimal amount)
    {
        return new OrderCreated(UUID.randomUUID().toString(),customerId,productId,quantity,amount, Instant.now());
    }



}
