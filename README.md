# 🌐🔍 Credit Card Fraud Detection - Real-Time ML Pipeline
### 🚀 End-to-End Streaming System using Kafka, FastAPI, XGBoost, Streamlit & Docker

> ⚠️ **Important:** This repository runs *only via Docker / Docker Compose*. Manual execution (`python app.py`, `streamlit run`, etc.) is **not supported** for reproducing the end-to-end pipeline. Everything below assumes Docker is available on your machine.

---

## 📌 Overview

This project provides a **real-time credit card fraud detection pipeline** using Kafka for ingestion, a Python consumer that scores transactions with XGBoost, FastAPI for on-demand predictions, Streamlit for visualization, and SQLite for persistence, all fully containerized via Docker.

---

## ✅ Quick highlights

- Docker-first: the full stack runs only inside containers.  
- Reproducible: clone → build the base image → `docker-compose up --build -d` → open dashboard.  
- Model files included: `model/xgboost_caliberated.joblib`, `model/standard_scaler.joblib`.

---

## 📁 Folder Structure & Explanation

```
credit-card-fraud-detection/
│
├── data/                                # Dataset + runtime databases
│
├── fastapi/                             # Fraud inference microservice
│   ├── app.py                           # FastAPI endpoints
│   ├── alert_email.py                   # Email alert handler
│   ├── Dockerfile                       # FastAPI container build file
│   └── requirements.txt                 # FastAPI dependencies
│
├── fraud-dashboard/                     # Streamlit dashboard module
│   └── realtime_dashboard.py            # Main dashboard file
│
├── model/                               # ML model artifacts
│   ├── xgboost_caliberated.joblib       # Trained classifier
│   └── standard_scaler.joblib           # Preprocessing scaler
│
├── notebook/                            # Training notebooks
│   └── Credit_Card_Fraud_detection.ipynb
│
├── producer/                            # Kafka transaction generator
│   ├── producer.py
│   ├── Dockerfile
│   └── requirements-producer.txt
│
├── consumer/                            # Kafka consumer (scores transactions)
│   ├── consumer.py
│   ├── alert_email.py
│   ├── Dockerfile
│   └── consumer-requirements.txt
│
├── .dockerignore                        # Excludes unnecessary files from Docker context
├── .gitignore                           # Files ignored by Git
├── .env                                 # Environment variables (not included in repo)
├── create_db.py                         # Database schema initializer
├── migrate_db.py                        # DB alteration scripts
├── etl.py                               # Loads dataset into DB
├── docker-compose.yml                   # Orchestrates entire pipeline
├── Dockerfile                           # Dashboard Dockerfile
├── Dockerfile.base                      # Cached heavy dependencies layer
├── realtime_dashboard.py                # Legacy dashboard entry
├── fraud_detection.db                   # Local DB created manually
└── requirements.txt                     # Dashboard requirements
```

---

## 🔒 `.env` Template (Use `Sample env.txt` in repo)
Add `.env` to `.gitignore`

---

## 🚀 Step-by-step Docker execution (recommended)

### A — Full stack with docker-compose

1. Build the base image, then build and start everything:

```bash
docker build -f Dockerfile.base -t fraud-base:py311-xgb .
docker-compose up --build -d
```

2. Check the containers are running:

```bash
docker-compose ps
```

3. View aggregated logs (follow):

```bash
docker-compose logs -f
```

4. To stop and remove containers (keep volumes):

```bash
docker-compose down
```

5. To stop and remove including volumes (WARNING: this deletes DB data):

```bash
docker-compose down -v
```

---

## 🔁 How to execute the container
## Start Zookeeper + Kafka via docker-compose, then start the stack

First pull the `zookeeper` and `kafka` images from docker using
```bash
# Pull Zookeeper Image from docker
docker pull bitnamilegacy/zookeeper:3.6.2

# Pull Kafka Image from docker
docker pull bitnamilegacy/kafka:3.4.0
```

If your `docker-compose.yml` already defines `zookeeper` and `kafka` services, you can bring them up first and wait, then start others:

```bash
# start only zookeeper first
docker-compose up -d zookeeper

# start only kafka (after 30 seconds of starting zookeeper)
docker-compose up -d kafka

# then start the rest (after starting kafka)
docker-compose up -d producer fraud_consumer fastapi fraud_dashboard
```

This is advisable just to ensure Kafka is ready before consumers connect.

---

## 🛠 Build individual containers (if you change code)

Rebuild specific services after code changes:

```bash
# for example rebuild only fastapi and fraud_consumer
docker-compose build fastapi fraud_consumer

# bring them up
docker-compose up -d fastapi fraud_consumer
```

---

- List Docker containers:

```bash
docker ps -a
```

- Remove a single container:

```bash
docker rm -f container_name
```

---

## 🧾 Database notes

- The SQLite DB files are created/managed at runtime in `data/` (or wherever your `docker-compose` mounts the volume). Do **not** commit `.db`, `.db-shm`, or `.db-wal` files to GitHub. Use `create_db.py` + `etl.py` to recreate schema and seed data if needed.

---

## ✅ Health checks & quick verification

1. `docker-compose ps` → ensure services show `Up`.  
2. `docker-compose logs -f fraud_consumer` → watch streaming predictions.  
3. Open dashboard: `http://localhost:8501` (or `FASTAPI_PORT` / `DASHBOARD_PORT` in `.env`).  
4. Test FastAPI health endpoint:

```bash
curl http://localhost:8000/health
```

5. Post a sample transaction to FastAPI `/predict` to confirm model loads and responds.

---

## 🖼 Screenshots

### Dashboard Images
![Dashboard - 1](https://raw.githubusercontent.com/helihathi/Credit-Card-Fraud-Detection/main/docs/dash1.jpg)
![Dashboard - 2](https://raw.githubusercontent.com/helihathi/Credit-Card-Fraud-Detection/main/docs/dash2.jpg)
![Dashboard - 3](https://raw.githubusercontent.com/helihathi/Credit-Card-Fraud-Detection/main/docs/dash3.jpg)
![Dashboard - 4](https://raw.githubusercontent.com/helihathi/Credit-Card-Fraud-Detection/main/docs/dash4.jpg)

---

## 🔗 Dataset (source & download)

This project uses the popular **Kaggle Credit Card Fraud Detection** dataset:

- **Kaggle dataset page:** https://www.kaggle.com/datasets/mlg-ulb/creditcardfraud

---

## 📜 License

This repository uses the **MIT License** (see `LICENSE`).
