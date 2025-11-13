from fastapi import FastAPI
from aiokafka import AIOKafkaProducer
import json

app = FastAPI()

# Kafka producer
producer = AIOKafkaProducer(
    bootstrap_servers='broker-1:19092,broker-2:19092,broker-3:19092'
)

@app.on_event("startup")
async def startup_event():
    await producer.start()

@app.on_event("shutdown")
async def shutdown_event():
    await producer.stop()

@app.get("/")
async def read_root():
    return {"message": "Hello from FastAPI Service 1"}

@app.post("/send-message")
async def send_message(message: str):
    try:
        # Send message to Kafka topic
        await producer.send_and_wait("test-topic", message.encode('utf-8'))
        return {"status": "Message sent", "message": message}
    except Exception as e:
        return {"status": "Error", "error": str(e)}