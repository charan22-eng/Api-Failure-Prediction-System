import os
import json
import logging
import asyncio
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from kafka import KafkaConsumer
from pymongo import MongoClient
import pandas as pd
from sklearn.ensemble import IsolationForest
from pydantic import BaseModel

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = FastAPI(title="API Failure Prediction ML Service")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["GET", "POST", "OPTIONS", "PUT", "DELETE"],
    allow_headers=["*"],
)

# Configuration
KAFKA_BROKER = os.getenv("KAFKA_BROKER", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "api-logs")
MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017")
MONGO_DB = os.getenv("MONGO_DB", "apimonitor")
MONGO_COLLECTION = os.getenv("MONGO_COLLECTION", "api_logs")

# MongoDB Setup
mongo_client = MongoClient(MONGO_URI)
db = mongo_client[MONGO_DB]
collection = db[MONGO_COLLECTION]

# Model Setup
model = IsolationForest(contamination=0.05, random_state=42)
is_model_trained = False
historical_data = []

def train_model():
    global is_model_trained, historical_data
    if len(historical_data) >= 50:
        df = pd.DataFrame(historical_data)
        X = df[['response_time']]
        model.fit(X)
        is_model_trained = True
        logger.info("Isolation Forest model retrained with %d samples.", len(historical_data))

def process_kafka_messages():
    global historical_data
    consumer = KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BROKER,
        value_deserializer=lambda m: json.loads(m.decode('utf-8')),
        auto_offset_reset='latest'
    )
    logger.info("Started Kafka Consumer for topic: %s", KAFKA_TOPIC)

    for message in consumer:
        log_data = message.value
        api = log_data.get('api')
        response_time = log_data.get('response_time')
        status = log_data.get('status')
        timestamp = log_data.get('timestamp')

        # Accumulate historical data
        historical_data.append({'response_time': response_time})
        if len(historical_data) > 1000:
            historical_data.pop(0)

        if not is_model_trained and len(historical_data) >= 50:
            train_model()
        elif len(historical_data) % 100 == 0:
            train_model()

        anomaly = 1 
        if is_model_trained:
            df_new = pd.DataFrame([{'response_time': response_time}])
            pred = model.predict(df_new)
            anomaly = int(pred[0])

        if status < 200 or status >= 300:
            anomaly = -1

        doc = {
            "api": api,
            "response_time": response_time,
            "status": status,
            "anomaly": anomaly,
            "timestamp": timestamp
        }

        collection.insert_one(doc)
        logger.info("Processed: API=%s, ResponseTime=%d, Status=%d, Anomaly=%d", api, response_time, status, anomaly)

@app.on_event("startup")
async def startup_event():
    import asyncio
    loop = asyncio.get_event_loop()
    loop.run_in_executor(None, process_kafka_messages)

@app.get("/health")
def health_check():
    return {"status": "up", "model_trained": is_model_trained, "data_points": len(historical_data)}

@app.get("/logs")
def get_logs(limit: int = 100):
    logs = list(collection.find({}, {"_id": 0}).sort("timestamp", -1).limit(limit))
    return logs


class ApiTargetInput(BaseModel):
    url: str
    name: str

@app.post("/targets")
def add_target(target: ApiTargetInput):
    target_collection = db["api_targets"]
    # Check if exists
    existing = target_collection.find_one({"url": target.url})
    if existing:
        return {"status": "error", "message": "Target already exists"}
    
    doc = {
        "url": target.url,
        "name": target.name,
        "isActive": True,
        "_class": "com.example.apimonitor.ApiTarget" # Needed for Spring Data MongoDB
    }
    target_collection.insert_one(doc)
    return {"status": "success", "message": "Target added explicitly"}

@app.get("/targets")
def get_targets():
    target_collection = db["api_targets"]
    targets = list(target_collection.find({}, {"_id": 0}))
    return targets

