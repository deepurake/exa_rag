#!/bin/bash
set -e

docker rm -f $(docker ps -aq)

# docker system prune -a --volumes


# Start docker compose in detached mode
docker compose -f docker-compose_whole.yml up -d

# echo "Waiting for docker compose to start..."

# # pip install -r requirements.txt

# # Wait for Kafka to be ready to accept connections
# while ! nc -z localhost 9092; do
#   sleep 1
# done

# echo "Kafka is up. Starting worker..."

# # Start the worker process
# python workers/kafka_worker.py

# echo "Worker started. You can now send jobs to Kafka."