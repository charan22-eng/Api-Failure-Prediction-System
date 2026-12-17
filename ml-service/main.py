import os
import json
import logging
from contextlib import asynccontextmanager
from threading import Event, Thread
from fastapi import FastAPI, Query, Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest
from fastapi.middleware.cors import CORSMiddleware
from kafka import KafkaConsumer
from pymongo import MongoClient
from latency import LatencyMonitor
from pydantic import BaseModel, ConfigDict, Field, HttpUrl

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

connected = Event()
measurements = Counter("monitor_measurements", "Stored probes by outcome", ["reason"])
latencies = Histogram("monitor_latency_seconds", "Successful HTTP request duration",
                      buckets=(.01, .025, .05, .1, .25, .5, 1, 2, 5, 10))
assignments = Gauge("monitor_consumer_assigned", "Consumer has a Kafka partition")
assignments.set_function(lambda: int(connected.is_set()))
reconnects = Counter("monitor_consumer_retries", "Consumer retries after failure")


@asynccontextmanager
async def lifespan(app):
    stop = Event()
    worker = Thread(target=process_kafka_messages, args=(stop,), daemon=True)
    worker.start()
    try:
        yield
    finally:
        stop.set()
        worker.join(timeout=5)
        mongo_client.close()


app = FastAPI(title="API monitoring service", lifespan=lifespan)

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
mongo_client = MongoClient(MONGO_URI, connect=False, serverSelectionTimeoutMS=3000)
db = mongo_client[MONGO_DB]
collection = db[MONGO_COLLECTION]

monitor = LatencyMonitor()


def process_kafka_messages(stop):
    # This dashboard is a live monitor. Reconnection resumes at the latest offset.
    while not stop.is_set():
        consumer = None
        try:
            consumer = KafkaConsumer(KAFKA_TOPIC, bootstrap_servers=KAFKA_BROKER,
                                     auto_offset_reset="latest", enable_auto_commit=False)
            while not stop.is_set():
                batches = consumer.poll(timeout_ms=1000, max_records=100)
                if consumer.assignment():
                    connected.set()
                else:
                    connected.clear()
                for messages in batches.values():
                    for message in messages:
                        if stop.is_set():
                            return
                        store_measurement(message.value)
        except Exception:
            reconnects.inc()
            logger.exception("Telemetry unavailable. Reconnecting in five seconds")
        finally:
            connected.clear()
            if consumer is not None:
                try:
                    consumer.close()
                except Exception:
                    logger.exception("Kafka cleanup failed")
        stop.wait(5)


def store_measurement(raw):
    try:
        data = json.loads(raw)
    except (ValueError, UnicodeError, TypeError):
        logger.warning("Skipping invalid JSON measurement")
        return
    if not isinstance(data, dict):
        return
    name, latency = data.get("api"), data.get("response_time")
    status, stamp = data.get("status"), data.get("timestamp")
    if (not isinstance(name, str) or not name.strip() or type(status) is not int
            or type(latency) is not int or latency < 0 or type(stamp) is not int):
        logger.warning("Skipping malformed measurement")
        return
    anomaly, reason = monitor.observe(name, status, latency)
    collection.insert_one({"api": name, "response_time": latency, "status": status,
                           "timestamp": stamp, "anomaly": anomaly, "reason": reason})
    measurements.labels(reason=reason).inc()
    if 200 <= status < 300:
        latencies.observe(latency / 1000)


@app.get("/metrics", include_in_schema=False)
def metrics():
    return Response(generate_latest(), headers={"Content-Type": CONTENT_TYPE_LATEST})


@app.get("/health")
def health_check():
    return {"status": "up" if connected.is_set() else "degraded", **monitor.summary()}

@app.get("/logs")
def get_logs(limit: int = Query(default=100, ge=1, le=1000)):
    logs = list(collection.find({}, {"_id": 0}).sort("timestamp", -1).limit(limit))
    return logs


class ApiTargetInput(BaseModel):
    model_config = ConfigDict(str_strip_whitespace=True)
    url: HttpUrl
    name: str = Field(min_length=1, max_length=100)

@app.post("/targets")
def add_target(target: ApiTargetInput):
    target_collection = db["api_targets"]
    url = str(target.url)
    existing = target_collection.find_one({"$or": [{"url": url}, {"name": target.name}]})
    if existing:
        return {"status": "error", "message": "Target URL or name already exists"}
    
    doc = {
        "url": url,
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
