package org.sahansha.orderplatform.common;

public final class Topics {
    public static final String ORDERS_CREATED="orders.created";
    /** Dead-letter topic used by inventory-service (DeadLetterPublishingRecoverer: "<topic>.DLT"). */
    public static final String ORDERS_CREATED_DLT = "orders.created.DLT";

    private Topics()
    {

    }
}
