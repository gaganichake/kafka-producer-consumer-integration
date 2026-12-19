#  run images already exist
docker compose up
# --build will force rebuild images
docker compose up --build
docker compose ps

curl localhost:19092/brokers
curl localhost:19092/topics
curl localhost:19092/topics/test-topic

# Open in separate terminal. Create topic
docker exec --workdir /opt/kafka/bin -it broker-1 sh
# Create topic test-topic with 3 partitions and replication factor of 1
./kafka-topics.sh --bootstrap-server localhost:9092 --create --topic test-topic --partitions 3 --replication-factor 1

# Open in separate terminal. Testing consumer.
docker exec --workdir /opt/kafka/bin -it broker-1 sh
# Display all consumer groups and their offsets using IP address of broker-1
./kafka-consumer-groups.sh --bootstrap-server localhost:9092 --all-groups --all-topics --describe
# Display all consumer groups and their offsets using container name of broker-1
./kafka-consumer-groups.sh --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --all-groups --all-topics --describe

docker stop producer-1
docker stop producer-2
docker stop consumer-A1
docker stop consumer-A2
docker stop consumer-A3
docker stop consumer-B1
docker stop consumer-B2
docker stop consumer-C1
docker stop redis-db
docker stop controller-1
docker stop controller-2
docker stop controller-3
docker stop broker-1
docker stop broker-2
docker stop broker-3

# Stop all containers
docker compose stop

# Stop and remove all containers
#docker compose down
