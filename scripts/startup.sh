#!/bin/bash

echo "Waiting for Kafka..."

sleep 20

bash /app/scripts/create_topics.sh

echo "Starting Producer..."

python producer.py