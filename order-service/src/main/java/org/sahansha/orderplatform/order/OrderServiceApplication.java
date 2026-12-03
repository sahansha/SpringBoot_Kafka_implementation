package org.sahansha.orderplatform.order;

import org.apache.kafka.common.protocol.types.Field;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class OrderServiceApplication {
    public static void main(String[] args)
    {
        SpringApplication.run(OrderServiceApplication.class,args);
    }
}
