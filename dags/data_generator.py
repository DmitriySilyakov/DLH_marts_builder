import json
import time
import random
from random import randint
from datetime import datetime
from kafka import KafkaProducer
from airflow import DAG
from airflow.operators.python import PythonOperator

KAFKA_BROKER = 'kafka:9092'
TOPIC_NAME = 'vending_messages'

def kafkaConn():
    producer = KafkaProducer(
        bootstrap_servers = [KAFKA_BROKER],
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )
    return producer

message_types = [
    'Paid',
    'Refunded',
    'Problem',
    'Info'
]
cities = [
    'Moscow',
    'Saint-Petersburg',
    'Ekaterinburg',
    'Himki',
    'Krasnogorsk',
    'Nizhniy Novgorod'
]

items = [
        "FreshBar Cola Original",
        "FreshBar Cola Banana",
        "FreshBar Cola Vanilla",
        "Tornado",
        "E-ON",
        "FreshBar Magic Skills",
        "Malahovskaya Active"
]

problems = [
    'Board error',
    'Paid error',
    'Motor error',
    'Mechanical error',
    'Program error'
]

information_messages = [
    'All OK',
    'Link is lost',
    'Check System',
    'Check pay terminal',
    'Check board connection'
]

def products_generating():
    products = []
    for product in range(randint(1, 15)):
        products.append(random.choice(items))
    return products

def generate_vending_data():
    message_type = random.choice(message_types)
    value = {
        'id': f"VA-N-000000{str(random.randint(1, 102))}",
        'timestamp': datetime.now().isoformat(),
        'value': {
            'message_type': message_type,
            'city': random.choice(cities),
            'sum_refund': randint(80,5000) if message_type == 'Refunded' else None,
            'sum_paid': randint(80, 5000) if message_type == 'Paid' else None,
            'products': products_generating() if message_type == 'Paid' or  message_type == 'Refunded' else None,
            'errors': random.choice(problems) if message_type == 'Problem' else None,
            'info': random.choice(information_messages) if message_type == 'Info' else None
        }
    }
    return value


def produce_messages():
    producer = kafkaConn()
    print(f'Start producing. Producer:{KAFKA_BROKER}, Topic: {TOPIC_NAME}')
    try:
        while True:
            data = generate_vending_data()
            producer.send(TOPIC_NAME, value = data)
            print(f"Sent message with id {data['id']}")
            future = producer.send(TOPIC_NAME, value=data)
            metadata = future.get(timeout=10)

            print(
                f"Sent id={data['id']}, "
                f"topic={metadata.topic}, "
                f"partition={metadata.partition}, "
                f"offset={metadata.offset}"
            )
            time.sleep(random.randint(1, 3))
    except KeyboardInterrupt:
        print("Stop producing")
    finally:
        producer.close()
        print(f"Producer stopped")


with DAG(
    dag_id="generate_vending_messages",
    description="Generate test vending messages for Kafka",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=["kafka", "vending"],
) as dag:

    generate_kafka_messages = PythonOperator(
        task_id="generate_kafka_messages",
        python_callable=produce_messages,
    )