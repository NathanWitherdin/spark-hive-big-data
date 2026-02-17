# Spark & Hive Big Data Processing

This project demonstrates distributed data processing using Apache Spark and Apache Hive.

It explores large-scale dataset analysis using multiple processing paradigms including HiveQL, Spark SQL, and Spark RDD-based computation.

The project was structured across several analytical tasks to compare performance, query design, and distributed execution strategies.

---

## Project Overview

The project focuses on:

- Processing large datasets using Apache Spark
- Writing analytical queries using HiveQL
- Implementing Spark applications using Scala
- Comparing RDD vs DataFrame approaches
- Executing distributed jobs via HDFS
- Evaluating performance and optimisation strategies

Each task represents a different big data processing scenario.

---

## Technologies Used

- Apache Spark
- Apache Hive
- Scala
- Hadoop Distributed File System (HDFS)
- Maven (via `pom.xml`)
- Shell scripting for job execution

---

## Task Breakdown

### Task 1 – Structured Data Processing

- HiveQL queries over structured banking data
- Spark-based Scala implementations
- Comparative query execution methods

Files:

- `Task_1a.hql`
- `Task_1b.hql`
- `Task_1c/`
- `Task_1d/`

---

### Task 2 – Semi-Structured Data Processing

- Twitter dataset analysis
- Hive-based queries
- Spark SQL and RDD implementations
- Data aggregation and filtering

Files:

- `Task_2a/`
- `Task_2b/`
- `Task_2b.hql`
- `Task_2c/`

---

### Task 3 – Large Text Corpus Analysis

- Document-word dataset processing
- Vocabulary mapping
- Word frequency computation
- Distributed counting strategies

Files:

- `Task_3a/`
- `Task_3b/`

---

### Bonus – RDD vs Spark SQL Comparison

Additional implementations exploring:

- Performance differences
- Optimisation trade-offs
- API design differences
- Scalability considerations

Files:

- `Task_BonusRDD/`
- `Task_BonusSpark/`

---

## Project Structure

```
spark-hive-big-data/

task1/
task2/
task3/
bonus/

put_data_in_hdfs.sh
```

Each task contains:

- `pom.xml` for Maven build configuration
- `build_and_run.sh` for execution
- Scala source files inside `src/`

---

## How to Run

### 1. Upload Data to HDFS

Use:

```bash
./put_data_in_hdfs.sh
```

(Assumes Hadoop environment is configured.)

### 2. Build and Execute Spark Jobs

Example:

```bash
cd task1/Task_1c
./build_and_run.sh
```

Each task directory contains its own execution script.

---

## What This Project Demonstrates

- Distributed computing concepts
- Big data query design
- Spark RDD vs DataFrame paradigms
- HiveQL integration with Spark
- Hadoop ecosystem familiarity
- Performance-aware data processing
- Batch processing workflow design

---

## Potential Improvements

- Performance benchmarking reports
- Cluster-based deployment examples
- Dockerised Spark environment
- CI-based build automation
- Data visualisation layer

---

## Portfolio Context

This repository demonstrates practical experience with big data frameworks and distributed computation.

It highlights understanding of:

- Hadoop ecosystem architecture
- Spark job execution lifecycle
- Query optimisation in distributed systems
- Batch-oriented analytics workflows
