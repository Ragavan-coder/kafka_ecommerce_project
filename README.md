# ShopNow: Real-Time E-Commerce Order Processing Using Apache Kafka

![Python](https://img.shields.io/badge/Python-3.12-blue)
![FastAPI](https://img.shields.io/badge/FastAPI-Backend-green)
![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-3.9.2-black)
![Platform](https://img.shields.io/badge/Platform-Ubuntu%20WSL-orange)

## 1. Project Overview

ShopNow is a real-time, event-driven e-commerce order processing pipeline developed using Python, FastAPI, Apache Kafka, and Google Sheets API.

The project demonstrates how an e-commerce application processes customer orders using an event-driven architecture.

When a customer places an order, the FastAPI backend publishes an order event to an Apache Kafka topic. A Python Kafka consumer receives the event, processes the order information, and automatically inserts the order details into Google Sheets.

The main objective is to demonstrate real-time event streaming, asynchronous processing, producer-consumer communication, Kafka partitions, offsets, and API integration.

## 2. Project Architecture

```text
                 CUSTOMER
                     |
                     v
             SHOPNOW WEBSITE
                  HTML
                     |
                     v
              FASTAPI BACKEND
                PRODUCER
                     |
                     v
               APACHE KAFKA
                orders topic
                     |
          +----------+----------+
          |          |          |
          v          v          v
      Partition 0 Partition 1 Partition 2
          |          |          |
          +----------+----------+
                     |
                     v
             PYTHON CONSUMER
                     |
                     v
             GOOGLE SHEETS API
                     |
                     v
             GOOGLE SPREADSHEET
                  Orders Tab
```

## 3. Technologies Used

| Technology | Purpose |
|---|---|
| Python | Application development |
| FastAPI | REST API backend |
| Apache Kafka 3.9.2 | Event streaming platform |
| ZooKeeper | Kafka coordination in ZooKeeper mode |
| kafka-python | Kafka producer and consumer |
| HTML, CSS, JavaScript | Customer website |
| Google Sheets API | Store processed orders |
| OAuth 2.0 | Google API authentication |
| Ubuntu WSL | Development environment |

## 4. How the Project Works

### Step 1: Customer Places an Order

The customer opens the ShopNow website and enters:

- Customer name
- Product name
- Product amount

After clicking the Place Order button, the website sends an HTTP POST request to the FastAPI backend.

API endpoint:

```http
POST /order
```

Example request:

```json
{
    "name": "Ragavan",
    "item": "Laptop",
    "amt": 55000
}
```

### Step 2: FastAPI Receives the Order

File: `app/main.py`

FastAPI receives the customer order and validates the input using Pydantic.

It generates an order ID and prepares an order event containing:

```json
{
    "order_id": "ORD202612111234567",
    "customer": "Ragavan",
    "product": "Laptop",
    "amount": 55000,
    "status": "PLACED",
    "order_time": "2026-12-11T12:30:00"
}
```

The example above illustrates the event structure.

### Step 3: Kafka Producer Publishes the Event

The FastAPI application uses KafkaProducer to send the order event to the Kafka topic.

```python
producer.send(
    "orders",
    value=data,
    partition=part
)
```

The event is serialized into JSON bytes before being transmitted.

### Step 4: Kafka Stores the Event

Apache Kafka receives the event and stores it in the `orders` topic.

The topic has three partitions:

- Partition 0
- Partition 1
- Partition 2

The producer distributes orders across the three partitions.

### Step 5: Python Consumer Reads the Event

File: `consumers/google_sheets_consumer.py`

The Python consumer subscribes to the `orders` topic.

It receives the event, deserializes the JSON message, and extracts the customer order information.

### Step 6: Google Sheets Stores the Order

The consumer connects to Google Sheets API and appends the order information to the `Orders` tab.

The spreadsheet contains:

| Field | Description |
|---|---|
| Order ID | Unique order identifier |
| Customer | Customer name |
| Product | Ordered product |
| Amount | Order amount |
| Status | Order status |
| Order Time | Order timestamp |
| Partition | Kafka partition number |
| Offset | Kafka message position |

## 5. Important Apache Kafka Concepts

### 5.1 Kafka Broker

A broker is a Kafka server responsible for receiving, storing, and serving messages.

This project uses one local Kafka broker.

### 5.2 Kafka Topic

A topic is a logical category used to organize messages.

This project uses:

```text
orders
```

All customer order events are published to this topic.

### 5.3 Kafka Partition

A partition is a division of a Kafka topic.

The `orders` topic contains three partitions.

Partitions allow Kafka to distribute messages and support parallel processing.

### 5.4 Kafka Offset

An offset is the sequential position of a message within a particular partition.

Example:

| Partition | Offset | Message |
|---|---:|---|
| 0 | 0 | Order A |
| 0 | 1 | Order B |
| 1 | 0 | Order C |
| 1 | 1 | Order D |
| 2 | 0 | Order E |

Each partition maintains its own offset sequence.

### 5.5 Producer

A producer publishes messages to Kafka topics.

In this project, FastAPI acts as the Kafka producer.

### 5.6 Consumer

A consumer reads messages from Kafka topics.

In this project, Python reads the order events and sends them to Google Sheets.

### 5.7 Consumer Group

A consumer group is a collection of consumers that coordinate to consume messages from Kafka topics.

The configured consumer group is:

```text
shopnow-google-sheets
```

### 5.8 Serialization and Deserialization

Serialization converts a Python object into bytes for transmission.

Deserialization converts received bytes back into a Python object.

Producer:

```python
value_serializer=lambda x: json.dumps(x).encode("utf-8")
```

Consumer:

```python
value_deserializer=lambda x: json.loads(x.decode("utf-8"))
```

### 5.9 Event-Driven Architecture

Event-driven architecture allows different application components to communicate through events.

The FastAPI producer publishes an order event, while the consumer independently processes it.

This separates order submission from downstream processing.

## 6. Project Folder Structure

```text
kafka_ecommerce_project/
│
├── app/
│   └── main.py
│
├── consumers/
│   └── google_sheets_consumer.py
│
├── website/
│   └── index.html
│
├── data/
│
├── excel/
│
├── google_auth.py
├── test_sheets.py
│
├── requirements.txt
├── README.md
├── .gitignore
│
├── credentials.json
├── token.json
│
└── .venv/
```

**Important:** `credentials.json`, `token.json`, and `.venv/` are local files or directories. They must not be uploaded to GitHub.

## 7. Prerequisites

Before running the project, install:

1. Ubuntu using Windows Subsystem for Linux.
2. Python 3.12.
3. Java runtime compatible with Kafka.
4. Apache Kafka 3.9.2.
5. Google Cloud project.
6. Google Sheets API enabled.
7. Google OAuth Desktop application credentials.

## 8. Installation and Setup

### Step 1: Clone the Repository

```bash
git clone https://github.com/YOUR_USERNAME/shopnow-kafka-pipeline.git

cd shopnow-kafka-pipeline
```

### Step 2: Create a Virtual Environment

```bash
python3 -m venv .venv

source .venv/bin/activate
```

### Step 3: Install Dependencies

```bash
pip install -r requirements.txt
```

### Step 4: Configure Google Sheets API

1. Open Google Cloud Console.
2. Create a Google Cloud project.
3. Enable Google Sheets API.
4. Configure OAuth consent and add your account as a test user if required.
5. Create an OAuth client ID.
6. Select Desktop App.
7. Download the OAuth credentials JSON file.
8. Save it as `credentials.json` in the project root.

Authenticate:

```bash
python google_auth.py
```

This generates `token.json` after successful authentication.

**Security:** Never upload `credentials.json` or `token.json` to GitHub. Every person running the project must configure their own Google credentials and spreadsheet access.

### Step 5: Start ZooKeeper

Open Terminal 1:

```bash
cd ~/kafka_2.13-3.9.2

bin/zookeeper-server-start.sh config/zookeeper.properties
```

Keep this terminal running.

### Step 6: Start Kafka Broker

Open Terminal 2:

```bash
cd ~/kafka_2.13-3.9.2

bin/kafka-server-start.sh config/server.properties
```

Keep this terminal running.

### Step 7: Create the Kafka Topic

Open Terminal 3:

```bash
cd ~/kafka_2.13-3.9.2

bin/kafka-topics.sh \
--create \
--topic orders \
--bootstrap-server localhost:9092 \
--partitions 3 \
--replication-factor 1
```

Verify:

```bash
bin/kafka-topics.sh \
--describe \
--topic orders \
--bootstrap-server localhost:9092
```

### Step 8: Start FastAPI

Open Terminal 4:

```bash
cd ~/kafka_ecommerce_project

source .venv/bin/activate

uvicorn app.main:app --host 0.0.0.0 --port 8000
```

Open the website:

```text
http://localhost:8000
```

API documentation:

```text
http://localhost:8000/docs
```

Health endpoint:

```text
http://localhost:8000/health
```

### Step 9: Start Python Consumer

Open Terminal 5:

```bash
cd ~/kafka_ecommerce_project

source .venv/bin/activate

python consumers/google_sheets_consumer.py
```

Expected message:

```text
ShopNow Google Sheets Consumer Started!
```

### Step 10: Monitor Kafka Messages

Open Terminal 6:

```bash
cd ~/kafka_2.13-3.9.2

bin/kafka-console-consumer.sh \
--bootstrap-server localhost:9092 \
--topic orders
```

This terminal displays incoming Kafka order events.

## 9. Complete Pipeline Testing

1. Start ZooKeeper.
2. Start the Kafka broker.
3. Create the `orders` topic if it does not exist.
4. Start FastAPI.
5. Start the Python consumer.
6. Start the Kafka console consumer.
7. Open the ShopNow website.
8. Enter customer and product details.
9. Click Place Order.
10. Observe the event in the Kafka console.
11. Observe the consumer processing message.
12. Verify the order in Google Sheets.

The order should travel through:

```text
Website
   |
   v
FastAPI
   |
   v
Kafka Producer
   |
   v
Kafka Topic
   |
   v
Kafka Consumer
   |
   v
Google Sheets
```

## 10. Troubleshooting

| Problem | Solution |
|---|---|
| Connection refused | Verify Kafka broker is running |
| Topic does not exist | Create the `orders` topic |
| FastAPI command not found | Activate the virtual environment |
| ModuleNotFoundError | Install project dependencies |
| Google authentication failure | Verify OAuth configuration |
| Google Sheets permission error | Verify spreadsheet access |
| No Kafka messages | Check FastAPI producer and topic |
| Consumer not processing | Check consumer logs and Kafka connection |

## 11. Current Implementation and Future Enhancements

### Implemented Features

- ShopNow e-commerce customer website.
- FastAPI order submission endpoint.
- Kafka producer integration.
- Kafka topic with three partitions.
- Python Kafka consumer.
- JSON serialization and deserialization.
- Google Sheets API integration.
- Order tracking using partition and offset.

### Future Enhancements

- MySQL or PostgreSQL integration.
- Real-time analytics dashboard.
- Separate customer and revenue reporting.
- Multiple independent consumers.
- Docker-based deployment.
- Improved retry and error-handling mechanisms.
- Dead-letter topic for failed events.
- Monitoring and alerting.

## 12. Learning Outcomes

This project demonstrates:

- REST API development with FastAPI.
- Apache Kafka architecture.
- Kafka producers and consumers.
- Topic and partition management.
- Message offsets and consumer groups.
- Event-driven application design.
- JSON serialization and deserialization.
- Third-party API integration.
- Real-time data pipeline development.

## 13. Author

**Ragavan S**

B.E. Computer Science and Engineering (Cyber Security)

Nandha Engineering College

---

**Project:** ShopNow Real-Time E-Commerce Order Processing Pipeline

**Core Technologies:** Python | FastAPI | Apache Kafka | Google Sheets API

**Development Environment:** Ubuntu WSL
