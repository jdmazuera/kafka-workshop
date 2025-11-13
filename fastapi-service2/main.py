from fastapi import FastAPI
from aiokafka import AIOKafkaConsumer
import asyncio
import logging

app = FastAPI()

# List to store received messages
received_messages = []

# Kafka consumer
consumer = AIOKafkaConsumer(
    'test-topic',
    bootstrap_servers='broker-1:19092,broker-2:19092,broker-3:19092',
    group_id='fastapi-service2-group',
    auto_offset_reset='earliest'
)

@app.on_event("startup")
async def startup_event():
    await consumer.start()
    # Start background task to consume messages
    asyncio.create_task(consume_messages())

@app.on_event("shutdown")
async def shutdown_event():
    await consumer.stop()

async def consume_messages():
    try:
        async for message in consumer:
            msg = message.value.decode('utf-8')
            received_messages.append(msg)
            logging.info(f"Received message: {msg}")
    except Exception as e:
        logging.error(f"Error consuming message: {e}")

@app.get("/")
async def read_root():
    return {"message": "Hello from FastAPI Service 2"}

@app.get("/messages")
async def get_messages():
    return {"messages": received_messages}