#!/bin/bash

# Check for the correct number of arguments
if [ "$#" -ne 3 ]; then
    echo "Usage: $0 <id> <name> <telephone>"
    echo "Example: ./send_messages.sh 123 'John Doe' '555-9876'"
    exit 1
fi

ID=$1
NAME=$2
TELEPHONE=$3

echo "Sending message to kafka-topic-first with ID: $ID and Name: $NAME"
curl -X POST -H "Content-Type: application/json" \
  -d "{\"id\": \"$ID\", \"name\": \"$NAME\"}" \
  http://localhost:8080/produce/first

echo -e "\n\nSending message to kafka-topic-second with ID: $ID and Telephone: $TELEPHONE"
curl -X POST -H "Content-Type: application/json" \
  -d "{\"id\": \"$ID\", \"telephone\": \"$TELEPHONE\"}" \
  http://localhost:8080/produce/second

echo -e "\n\nSending message to kafka-topic-dlq with ID: $ID and Telephone: $TELEPHONE"
curl -X POST -H "Content-Type: application/json" \
  -d "{\"id\": \"$ID\", \"telephone\": \"$TELEPHONE\"}" \
  http://localhost:8080/produce/dlq

echo -e "\n\nSending message to kafka-topic-dlq with ID: $ID and Name: $NAME"
curl -X POST -H "Content-Type: application/json" \
  -d "{\"id\": \"$ID\", \"name\": \"$NAME\"}" \
  http://localhost:8080/produce/dlq

echo -e "\n"
