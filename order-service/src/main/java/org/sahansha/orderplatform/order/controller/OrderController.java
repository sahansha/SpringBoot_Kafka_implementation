package org.sahansha.orderplatform.order.controller;

import org.apache.kafka.common.protocol.types.Field;
import org.sahansha.orderplatform.order.dto.CreateOrderRequest;
import org.sahansha.orderplatform.order.service.OrderService;
import org.springframework.web.bind.annotation.*;

import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ExecutionException;

@RestController
@RequestMapping("/orders")
public class OrderController {

    private final OrderService orderService;

    public OrderController(OrderService orderService) {
        this.orderService = orderService;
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

    @PostMapping("/stream")
    public Map<String, Object> stream(@RequestParam(defaultValue = "5") int perSecond,
                                      @RequestParam(defaultValue = "120") int seconds,
                                      @RequestParam(defaultValue = "10") int customers) {
        return orderService.stream(perSecond, seconds, customers);
    }
}
