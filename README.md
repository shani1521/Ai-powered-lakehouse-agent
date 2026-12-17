# AI-Powered Lakehouse Agent

An AI-assisted data engineering project that simplifies the creation and execution of data pipelines using a modern lakehouse architecture.

The project combines a language-model-powered agent with Apache Airflow, Apache Spark, Apache Iceberg and HDFS to interpret data-processing requests, generate pipeline specifications and coordinate their execution.

## Overview

The Lakehouse Agent aims to make data pipeline development more flexible by allowing users to describe their data-processing requirements in natural language.

The agent interprets the request, identifies the required transformations and coordinates pipeline execution. The current implementation demonstrates this workflow using employee data provided as a CSV file.

## Architecture

The project follows the Medallion Architecture:

- **Bronze Layer:** Stores ingested raw data.
- **Silver Layer:** Handles data cleaning, validation and transformation.
- **Gold Layer:** Produces structured, analytics-ready datasets.

Apache Spark performs data processing, Apache Iceberg manages lakehouse tables and snapshots, and HDFS provides distributed storage. Apache Airflow handles workflow orchestration.

## How It Works

1. A user submits a data-processing request in natural language.
2. The AI agent interprets the request and identifies the required transformations.
3. A pipeline specification is generated.
4. Apache Airflow orchestrates the pipeline execution.
5. Apache Spark processes the input data through the Bronze, Silver and Gold layers.
6. Data-quality checks identify invalid, missing or duplicate records.
7. Processed data is stored in Iceberg tables in the lakehouse warehouse.
8. The pipeline verifies committed Iceberg snapshots and reports the execution result.

The current workflow has been tested with employee CSV data, including data-quality validation and snapshot verification across all three layers.

## Technology Stack

- **Python** – Agent logic and pipeline development
- **Qwen / LLM** – Natural-language request interpretation
- **Apache Airflow** – Workflow orchestration
- **Apache Spark** – Distributed data processing
- **Apache Iceberg** – Lakehouse table format and snapshot management
- **HDFS** – Distributed storage
- **Docker Compose** – Containerized services
- **uv** – Python dependency management

## Future Improvements

### 1. Automated Batch Ingestion

Move beyond manually supplied CSV files by introducing an automated file-arrival workflow.

- Monitor a configured landing directory for new files.
- Trigger an Airflow DAG automatically when a new file arrives.
- Validate file formats and schemas before processing.
- Run the complete Bronze, Silver and Gold pipeline.
- Store processed data in the lakehouse warehouse.
- Track processed files to prevent duplicate ingestion.

This would make the pipeline event-driven rather than dependent on manual execution.

### 2. Real-Time Streaming

Extend the architecture to support continuously arriving data instead of processing only individual files.

- Integrate Apache Kafka as a streaming data source.
- Use Spark Structured Streaming to process incoming events.
- Write streaming data into Iceberg tables.
- Support near-real-time data-quality checks and analytics.

### 3. Schema Evolution and Drift Handling

Improve the pipeline's ability to handle changes in incoming data structures.

- Detect new, missing or modified columns.
- Identify data-type changes and unexpected schema variations.
- Validate incoming schemas against expected table definitions.
- Apply compatible schema updates to Iceberg tables safely.
- Handle incompatible changes through validation failures or review mechanisms instead of silently processing incorrect data.

### 4. Additional Improvements

- Support more input formats, including JSON, Parquet and database sources.
- Improve monitoring, logging and failure recovery.
- Introduce configurable data-quality rules and pipeline scheduling.
- Add a web interface for submitting requests and monitoring executions.

## Project Status

The current implementation demonstrates an end-to-end, AI-assisted batch lakehouse workflow using CSV input, with natural-language request interpretation, Airflow orchestration, Spark processing, data-quality validation and Iceberg snapshot verification.

Automated file-arrival ingestion, real-time streaming and advanced schema evolution handling are planned extensions.
