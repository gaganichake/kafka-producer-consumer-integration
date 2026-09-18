cd git/kafka-java-demo || exit

# Run a single broker with three partitions
docker run -d \
      --name broker \
      -p 9092:9092 \
      -e KAFKA_BROKER_ID=1 \
      -e KAFKA_NODE_ID=1 \
      -e KAFKA_PROCESS_ROLES=broker,controller \
      -e KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093 \
      -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://localhost:9092 \
      -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
      -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
      -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 \
      -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
      -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \
      -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 \
      -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 \
      -e KAFKA_NUM_PARTITIONS=3 \
      apache/kafka:latest

curl localhost:9092/brokers

# These scripts  does not required Java code to test.

# Test producing messages and consuming those messages using provided scripts.
docker exec --workdir /opt/kafka/bin -it broker sh
./kafka-topics.sh --bootstrap-server localhost:9092 --create --topic test-topic
# ./kafka-topic.sh --bootstrap-server localhost:9092 --create --topic test-topic --replication-factor 1 --partitions 1

# Open in separate terminal. Testing producer.
docker exec --workdir /opt/kafka/bin -it broker sh
./kafka-console-producer.sh --bootstrap-server localhost:9092 --topic test-topic
>hello world

# Open in separate terminal. Testing consumer.
docker exec --workdir /opt/kafka/bin -it broker sh
./kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic test-topic --from-beginning

# Go back to produce terminal and produce new messages
>this is a test messages

# Come back to consumer terminal and see new messages received.
>this is a test messages

# Go back to produce terminal and produce more messages
>this is a 3rd messages

# Come back to consumer terminal and see more messages received..
>this is a 3rd messages

# Open in separate terminal. Testing consumer with offset.
# The partition is required when offset is specified.
docker exec --workdir /opt/kafka/bin -it broker sh
./kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic test-topic --partition 1 --offset 0
./kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic test-topic --partition 1 --offset 1
./kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic test-topic --partition 1 --offset 2
./kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic test-topic --partition 1 --offset 3

# --offset earliest and --from-beginning both produce same result.
# However, the --partition is required when --offset is specified.
./kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic test-topic --partition 2 --offset earliest
./kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic test-topic --partition 3 --from-beginning

# Messages will be consumed from all partition when --partition is not specified.
./kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic test-topic --from-beginning

# --offset latest means from the end (default: latest)
./kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic test-topic --partition 3 --offset latest

# Go to the first terminal where you ran the broker.
# exit out of /opt/kafka/bin $
exit
# Stop the container "broker"
docker stop broker
# Optionally remove the container.
docker rm -f broker
