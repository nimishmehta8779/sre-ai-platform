
import os
import time
import random
import logging
from flask import Flask, request, jsonify
from flask_cors import CORS
from google.cloud import firestore

app = Flask(__name__)
CORS(app) # Enable CORS for all routes

# Configure Logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("mock-backend")

# Initialize Firestore
db = firestore.Client()
COLLECTION = "mock_tasks"

@app.route("/api/health", methods=["GET"])
def health():
    return jsonify({"status": "ok", "tier": "backend"}), 200

@app.route("/api/tasks", methods=["GET"])
def get_tasks():
    """
    Simulates a database fetch with:
    - Normal latency (50-200ms)
    - Occasional performance degradation (1s - 3s)
    - 5% chance of database 'timeout' (500 error)
    """
    start_time = time.time()
    
    # Simulate Failure Modes
    dice_roll = random.random()
    
    # 5% chance of explicit error
    if dice_roll < 0.05:
        logger.error("Internal Server Error: Database connection timeout")
        return jsonify({"error": "Database timeout"}), 500
    
    # 10% chance of high latency (P90+ simulation)
    if dice_roll < 0.15:
        delay = random.uniform(1.0, 3.0)
        logger.warning(f"High latency detected: {delay:.2f}s")
        time.sleep(delay)
    else:
        # Normal operations
        time.sleep(random.uniform(0.05, 0.2))
        
    try:
        # Real Firestore interaction for "Database Layer" metrics
        docs = db.collection(COLLECTION).limit(10).stream()
        tasks = [{"id": doc.id, **doc.to_dict()} for doc in docs]
        
        duration = time.time() - start_time
        logger.info(f"Successfully fetched {len(tasks)} tasks in {duration:.3f}s")
        
        return jsonify({
            "tasks": tasks,
            "latency": duration,
            "version": "1.0.0"
        }), 200
        
    except Exception as e:
        logger.error(f"Firestore Error: {e}")
        return jsonify({"error": str(e)}), 500

@app.route("/api/tasks", methods=["POST"])
def add_task():
    """Simulates a write operation."""
    data = request.json or {}
    title = data.get("title", f"Task {int(time.time())}")
    
    try:
        doc_ref = db.collection(COLLECTION).add({
            "title": title,
            "created_at": firestore.SERVER_TIMESTAMP,
            "status": "pending"
        })
        return jsonify({"id": doc_ref[1].id, "message": "Task created"}), 201
    except Exception as e:
        logger.error(f"Firestore Write Error: {e}")
        return jsonify({"error": str(e)}), 500

if __name__ == "__main__":
    port = int(os.environ.get("PORT", 8080))
    app.run(host="0.0.0.0", port=port)
