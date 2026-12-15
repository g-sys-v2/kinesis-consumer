# Data Engineer Take-Home Challenge: Mini ETL Pipeline

## Description
This software spins up a set of services to simulate consumption of a text article stream. The program generates the
stream, consumes it, enriches each record with metadata and an average wordcount, and writes the result to a local
S3 bucket in Parquet format, as well as outputting the top N records of the stream afterwards.

### Services
Each of the aforementioned steps is executed by a Docker microservice, as follows:

#### article-publisher
Initializes a `localstack` instance and local S3 bucket `my-bucket` and runs a dummy Kinesis stream that generates articles as 
random text.

#### article-processor
Creates a Metaflow instance to consume the Kinesis stream and writes results to `s3://my-bucket/enriched` as parquet 
files. Enriches each article with metadata and an average word count.

Note: The Metaflow instance generates one task per shard and overwrites records emanating from retried tasks, rather
than writing duplicates.

#### article-reader
Reads parquet files from local bucket into a `pandas` dataframe and prints the top N records.

## Setup Instructions

### Environment Setup
Ensure Docker and Docker Compose are installed on your system. The provided `docker-compose.yml` includes services for 
LocalStack (simulating AWS S3, Kinesis, and Metaflow).

### Run
`docker compose up` 

## Acknowledgment
Created by George Tretyakov based on coding assessment prompt provided by Rad AI.

11.30.2026