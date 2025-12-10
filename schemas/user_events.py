# schemas/user_events.py
user_event_schema = {
    "type": "record",
    "name": "UserEvent",
    "fields": [
        {"name": "event_id", "type": "string"},
        {"name": "user_id", "type": "string"},
        {"name": "event_type", "type": {"type": "enum", "name": "EventType", 
                "symbols": ["VIEW_PRODUCT", "ADD_TO_CART", "REMOVE_FROM_CART", 
                           "SEARCH", "CLICK_AD", "USER_LOGIN", "USER_LOGOUT"]}},
        {"name": "product_id", "type": ["null", "string"]},
        {"name": "category", "type": ["null", "string"]},
        {"name": "price", "type": ["null", "float"]},
        {"name": "timestamp", "type": "long"},
        {"name": "session_id", "type": "string"},
        {"name": "device_type", "type": {"type": "enum", "name": "DeviceType",
                "symbols": ["MOBILE", "DESKTOP", "TABLET"]}},
        {"name": "location", "type": "string"}
    ]
}

# schemas/transactions.py
transaction_schema = {
    "type": "record",
    "name": "Transaction",
    "fields": [
        {"name": "transaction_id", "type": "string"},
        {"name": "user_id", "type": "string"},
        {"name": "order_total", "type": "float"},
        {"name": "items", "type": {"type": "array", "items": {
            "type": "record",
            "name": "OrderItem",
            "fields": [
                {"name": "product_id", "type": "string"},
                {"name": "quantity", "type": "int"},
                {"name": "price", "type": "float"}
            ]
        }}},
        {"name": "payment_method", "type": {"type": "enum", "name": "PaymentMethod",
                "symbols": ["CREDIT_CARD", "PAYPAL", "APPLE_PAY", "GOOGLE_PAY"]}},
        {"name": "timestamp", "type": "long"},
        {"name": "shipping_address", "type": "string"},
        {"name": "ip_address", "type": "string"}
    ]
}