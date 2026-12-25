# Real-Time Order Analytics with Apache Flink

A streaming pipeline that reads e-commerce orders from Kafka and uses Flink SQL to:

1. calculate revenue and order count per category, every minute
2. flag high-value orders (above 15,000) as they arrive

The orders are fake and come from a small Python script.

## Architecture

```text
                 producer.py  (fake orders)
                      |
                      v
             Kafka topic: orders
                      |
          +-----------+-----------+
          |                       |
          v                       v
   Flink SQL job 1         Flink SQL job 2
   revenue per category    orders above 15,000
   every 1 minute          flagged on arrival
          |                       |
          v                       v
   category_revenue        high_value_alerts
        (CSV)                   (CSV)
```

## Tech stack

Apache Flink 1.20 (Flink SQL), Apache Kafka 3.9, Python 3, Ubuntu

## Project structure

```
flink-order-analytics/
├── README.md
├── requirements.txt
├── producer/producer.py     # sends fake orders to Kafka
├── sql/flink_jobs.sql       # tables and both Flink jobs
├── scripts/setup.sh         # downloads Flink and Kafka
└── docs/                    # screenshots
```

## How to run

**1. Set up**

```bash
sudo apt install -y openjdk-17-jdk python3-venv wget
./scripts/setup.sh
```

**2. Start Kafka** (terminal 1)

```bash
cd ~/flink-project/kafka_2.13-3.9.0
bin/kafka-server-start.sh config/kraft/server.properties
```

**3. Create the topic and start the producer** (terminal 2, from this repo's folder)

```bash
~/flink-project/kafka_2.13-3.9.0/bin/kafka-topics.sh --create --topic orders --bootstrap-server localhost:9092
python3 -m venv venv && source venv/bin/activate
pip install -r requirements.txt
python producer/producer.py
```

**4. Start Flink and submit the jobs** (terminal 3, from this repo's folder)

```bash
~/flink-project/flink-1.20.0/bin/start-cluster.sh
~/flink-project/flink-1.20.0/bin/sql-client.sh -f "$PWD/sql/flink_jobs.sql"
```

**5. See the results**

- Flink dashboard: http://localhost:8081
- Output files: `/tmp/flink/category_revenue` and `/tmp/flink/high_value_alerts`

**6. Stop**

```bash
~/flink-project/flink-1.20.0/bin/stop-cluster.sh
```

Press `Ctrl+C` in the Kafka and producer terminals.

## Design choices

| Choice | Reason |
|---|---|
| Event time | An order counts in the minute it was placed, even if it reaches Flink late |
| 5-second watermark | Waits briefly for late orders; anything later is dropped from the totals |
| 1-minute tumbling window | Windows do not overlap, so each order is counted once |
| Checkpoint every 10 seconds | Flink saves its state and Kafka offsets, and restarts from there after a failure |

The producer makes about 5% of orders 1 to 20 seconds late, to exercise the watermark.

## Possible improvements

- Write results to PostgreSQL and show them in Grafana
- Send orders that are too late to a separate table
- Add more Kafka partitions and raise Flink's parallelism
