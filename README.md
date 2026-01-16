# Ensure Consistency in Streaming Pipelines

[![Coursera](https://img.shields.io/badge/Coursera-Course-blue)](https://www.coursera.org)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)

This repository contains code demos and materials for the Coursera course **"Ensure Consistency in Streaming Pipelines"**. Learn how to build reliable streaming data pipelines with proper delivery guarantees.

## Course Overview

Modern data systems require real-time processing with strong consistency guarantees. This course teaches you how to:

- Choose appropriate delivery guarantees for different use cases
- Implement exactly-once processing with Kafka, Spark, and Hudi
- Configure watermarks based on empirical arrival patterns
- Make data-driven architectural decisions

## Repository Structure

```
.
├── module1/                    # Delivery Guarantees & Architecture
│   ├── M1-V3.html             # Interactive architecture visualization
│   ├── Requirements_Matrix_Template.xlsx
│   └── README.md
│
├── module2/                    # Exactly-Once Processing Demo
│   ├── exactly_once_demo.py   # Standalone demo (no dependencies)
│   ├── kafka_producer.py      # Transactional Kafka producer
│   ├── spark_streaming.py     # Spark with checkpointing
│   ├── validate_results.py    # Results validation
│   ├── docker-compose.yml     # Full infrastructure stack
│   ├── setup.sh               # Setup automation
│   ├── M2-V3.html            # Technical visualization
│   └── README.md
│
├── module3/                    # Watermark Evaluation
│   ├── M3V3_Watermark_Evaluation.ipynb  # Analysis notebook
│   ├── generate_gps_events.py # Data generator
│   ├── gps_events.csv         # Sample dataset
│   └── README.md
│
├── .env.example               # Environment variables template
├── .gitignore
└── README.md                  # This file
```

## Prerequisites

- Python 3.8+
- Docker and Docker Compose (for Module 2 full stack)
- Jupyter Notebook (for Module 3)

## Quick Start

### 1. Clone the Repository

```bash
git clone https://github.com/desirit/coursera-Ensure-Consistency-in-Streaming-Pipelines.git
cd coursera-Ensure-Consistency-in-Streaming-Pipelines
```

### 2. Set Up Python Environment

```bash
python -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate
pip install -r requirements.txt
```

### 3. Explore the Modules

Each module has its own README with detailed instructions:

- **[Module 1](module1/README.md)** - Start here for architecture concepts
- **[Module 2](module2/README.md)** - Hands-on exactly-once implementation
- **[Module 3](module3/README.md)** - Data-driven watermark analysis

## Module Highlights

### Module 1: Delivery Guarantees

Learn the three delivery guarantees and when to use each:

| Guarantee | Data Loss | Duplicates | Use Case |
|-----------|-----------|------------|----------|
| **Exactly-Once** | None | None | Financial transactions, compliance |
| **At-Least-Once** | None | Possible | Analytics (with dedup) |
| **At-Most-Once** | Possible | None | Monitoring, metrics |

### Module 2: Exactly-Once Implementation

Three-layer coordination for end-to-end exactly-once:

```
Layer 1: Kafka Producer     → Idempotence + Transactions
Layer 2: Spark Streaming    → Checkpointing
Layer 3: Hudi Sink          → Primary key + Upsert
```

**Quick Demo (no infrastructure required):**
```bash
cd module2
python exactly_once_demo.py
```

### Module 3: Watermark Configuration

Data-driven approach to handling late events:

```bash
cd module3
jupyter notebook M3V3_Watermark_Evaluation.ipynb
```

## Tech Stack

| Technology | Purpose |
|------------|---------|
| Apache Kafka | Message broker with transactions |
| Apache Spark | Structured Streaming |
| Apache Hudi | Data lake with upsert capability |
| MinIO | S3-compatible storage |
| DuckDB | Lightweight SQL validation |
| Jupyter | Interactive analysis |

## Dependencies

Create `requirements.txt` or install directly:

```bash
pip install confluent-kafka pyspark pandas numpy matplotlib duckdb jupyter
```

## Environment Configuration

Copy the example environment file:

```bash
cp .env.example .env
```

Edit `.env` to customize settings (optional - defaults work for demos).

## Contributing

This is educational material for the Coursera course. If you find issues:

1. Open an issue describing the problem
2. Submit a pull request with fixes

## License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.

## Acknowledgments

- Apache Software Foundation for Kafka, Spark, and Hudi
- Confluent for the Python Kafka client
- The Coursera platform and learners

---

**Happy Learning!** If you have questions about the course content, please use the Coursera discussion forums.
