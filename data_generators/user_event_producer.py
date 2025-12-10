# data_generators/user_event_producer.py
import json
import time
import random
from datetime import datetime
from typing import Dict, Any
from kafka import KafkaProducer
from faker import Faker
import logging
import sys
import os

# Constants
KAFKA_BOOTSTRAP_SERVERS = 'localhost:9092'

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

class EcommerceDataGenerator:
    def __init__(self, bootstrap_servers: str = KAFKA_BOOTSTRAP_SERVERS):
        """Initialize Kafka producer and data generator"""
        self.bootstrap_servers = os.getenv('KAFKA_BROKERS', bootstrap_servers)
        
        # Initialize Kafka producer with error handling
        self.producer = KafkaProducer(
            bootstrap_servers=self.bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            acks='all',  # Wait for all replicas to acknowledge
            retries=5,   # Retry on failures
            max_in_flight_requests_per_connection=1  # Ensure ordering
        )
        
        self.fake = Faker()
        
        # Product catalog simulation
        self.products = [
            {"id": f"prod_{i:04d}", "name": self.fake.word().capitalize(), 
             "category": random.choice(['Electronics', 'Clothing', 'Books', 'Home', 'Sports']),
             "price": round(random.uniform(10, 2000), 2)}
            for i in range(1, 101)
        ]
        
        # User base
        self.users = [f"user_{i:05d}" for i in range(1, 1001)]
        
        logger.info(f"Initialized generator with Kafka at {self.bootstrap_servers}")
        logger.info(f"Product catalog: {len(self.products)} products")
        logger.info(f"User base: {len(self.users)} users")
    
    def generate_user_event(self) -> Dict[str, Any]:
        """Generate a simulated user interaction event"""
        event_types = [
            'PAGE_VIEW', 'PRODUCT_VIEW', 'ADD_TO_CART', 
            'REMOVE_FROM_CART', 'SEARCH', 'WISHLIST_ADD',
            'CLICK_BANNER', 'USER_LOGIN', 'USER_LOGOUT'
        ]
        
        product = random.choice(self.products)
        user_id = random.choice(self.users)
        
        event = {
            "event_id": f"evt_{int(datetime.now().timestamp() * 1000)}",
            "user_id": user_id,
            "event_type": random.choice(event_types),
            "product_id": product['id'],
            "product_name": product['name'],
            "category": product['category'],
            "price": product['price'],
            "timestamp": int(datetime.now().timestamp() * 1000),
            "session_id": f"session_{self.fake.uuid4()[:8]}",
            "device_type": random.choice(['MOBILE', 'DESKTOP', 'TABLET']),
            "os": random.choice(['iOS', 'Android', 'Windows', 'macOS']),
            "browser": random.choice(['Chrome', 'Safari', 'Firefox', 'Edge']),
            "location": {
                "city": self.fake.city(),
                "country": self.fake.country_code(),
                "ip": self.fake.ipv4()
            },
            "url": f"https://example.com/products/{product['id']}",
            "referrer": random.choice(['google', 'direct', 'social', 'email', 'affiliate']),
            "user_agent": self.fake.user_agent()
        }
        
        # Add quantity for cart events
        if event['event_type'] in ['ADD_TO_CART', 'REMOVE_FROM_CART']:
            event['quantity'] = random.randint(1, 5)
        
        return event
    
    def generate_transaction(self) -> Dict[str, Any]:
        """Generate a purchase transaction"""
        user_id = random.choice(self.users)
        num_items = random.randint(1, 5)
        
        items = []
        for _ in range(num_items):
            product = random.choice(self.products)
            items.append({
                "product_id": product['id'],
                "name": product['name'],
                "quantity": random.randint(1, 3),
                "unit_price": product['price'],
                "subtotal": round(product['price'] * random.randint(1, 3), 2)
            })
        
        total = sum(item['subtotal'] for item in items)
        
        transaction = {
            "transaction_id": f"txn_{int(datetime.now().timestamp() * 1000)}",
            "user_id": user_id,
            "timestamp": int(datetime.now().timestamp() * 1000),
            "order_total": round(total, 2),
            "tax": round(total * 0.08, 2),
            "shipping": random.choice([0, 4.99, 9.99]),
            "items": items,
            "payment_method": random.choice(['CREDIT_CARD', 'PAYPAL', 'APPLE_PAY', 'GOOGLE_PAY']),
            "payment_status": 'COMPLETED',
            "shipping_address": {
                "street": self.fake.street_address(),
                "city": self.fake.city(),
                "state": self.fake.state_abbr(),
                "zip_code": self.fake.zipcode(),
                "country": self.fake.country_code()
            },
            "contact_email": self.fake.email(),
            "loyalty_points_earned": int(total / 10)
        }
        
        return transaction
    
    def generate_inventory_update(self) -> Dict[str, Any]:
        """Generate inventory stock update"""
        product = random.choice(self.products)
        
        return {
            "update_id": f"inv_{int(datetime.now().timestamp() * 1000)}",
            "product_id": product['id'],
            "product_name": product['name'],
            "category": product['category'],
            "timestamp": int(datetime.now().timestamp() * 1000),
            "warehouse_id": f"warehouse_{random.randint(1, 5)}",
            "stock_change": random.randint(-100, 200),
            "current_stock": random.randint(0, 1000),
            "reorder_threshold": 50,
            "supplier_id": f"supplier_{random.randint(1, 20)}",
            "update_type": random.choice(['RESTOCK', 'SALE', 'RETURN', 'ADJUSTMENT', 'DAMAGE'])
        }
    
    def send_to_kafka(self, topic: str, data: Dict[str, Any]):
        """Send data to Kafka topic"""
        try:
            future = self.producer.send(topic, data)
            # Wait for send confirmation
            record_metadata = future.get(timeout=10)
            logger.debug(f"Sent to {topic}[{record_metadata.partition}] offset {record_metadata.offset}")
        except Exception as e:
            logger.error(f"Failed to send to Kafka: {e}")
    
    def produce_events(self, events_per_second: int = 50):
        """Main loop to produce events"""
        logger.info(f"Starting to produce {events_per_second} events per second")
        
        try:
            while True:
                events_this_cycle = 0
                start_time = time.time()
                
                # Produce multiple events in each cycle
                for _ in range(events_per_second):
                    # 70% user events, 20% transactions, 10% inventory
                    rand = random.random()
                    
                    if rand < 0.7:
                        event = self.generate_user_event()
                        self.send_to_kafka('user_events', event)
                    elif rand < 0.9:
                        transaction = self.generate_transaction()
                        self.send_to_kafka('transactions', transaction)
                    else:
                        inventory = self.generate_inventory_update()
                        self.send_to_kafka('inventory_updates', inventory)
                    
                    events_this_cycle += 1
                
                # Sleep to maintain target rate
                elapsed = time.time() - start_time
                sleep_time = max(0, 1 - elapsed)
                
                if events_this_cycle > 0:
                    logger.info(f"Produced {events_this_cycle} events in {elapsed:.2f}s")
                
                time.sleep(sleep_time)
                
        except KeyboardInterrupt:
            logger.info("Shutting down generator...")
        except Exception as e:
            logger.error(f"Generator error: {e}")
        finally:
            self.producer.flush()
            self.producer.close()
            logger.info("Generator stopped")

# Create Kafka topics automatically
def create_kafka_topics(bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS):
    """Create required Kafka topics if they don't exist"""
    from kafka.admin import KafkaAdminClient, NewTopic
    
    try:
        admin_client = KafkaAdminClient(
            bootstrap_servers=bootstrap_servers,
            client_id='data-generator'
        )
        
        topics = [
            NewTopic(name='user_events', num_partitions=3, replication_factor=1),
            NewTopic(name='transactions', num_partitions=2, replication_factor=1),
            NewTopic(name='inventory_updates', num_partitions=1, replication_factor=1)
        ]
        
        admin_client.create_topics(new_topics=topics, validate_only=False)
        logger.info("Kafka topics created successfully")
        admin_client.close()
    except Exception as e:
        logger.warning(f"Could not create topics (might already exist): {e}")

if __name__ == "__main__":
    # Get Kafka brokers from environment or use default
    kafka_brokers = os.getenv('KAFKA_BROKERS', KAFKA_BOOTSTRAP_SERVERS)
    
    # Wait a bit for Kafka to be ready
    logger.info(f"Connecting to Kafka at {kafka_brokers}")
    time.sleep(5)
    
    # Create topics
    create_kafka_topics(kafka_brokers)
    
    # Start generating data
    generator = EcommerceDataGenerator(kafka_brokers)
    generator.produce_events(events_per_second=100)  # 100 events/sec