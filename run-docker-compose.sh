#  run images already exist
docker-compose up
# --build will force rebuild images
docker-compose up --build
docker-compose ps

curl localhost:19092/brokers
curl localhost:19092/topics
curl localhost:19092/topics/test-topic


# Open in separate terminal. Create topic
docker exec --workdir /opt/kafka/bin -it broker-1 sh
./kafka-topics.sh --bootstrap-server localhost:9092 --create --topic test-topic

# Open in separate terminal. Testing consumer.
docker exec --workdir /opt/kafka/bin -it broker-1 sh
./kafka-consumer-groups.sh --bootstrap-server localhost:9092 --all-groups --all-topics --describe
./kafka-consumer-groups.sh --bootstrap-server broker-1:9092,broker-2:9092,broker-3:9092 --all-groups --all-topics --describe

docker stop consumerApp-A1
docker stop consumerApp-A2
docker stop consumerApp-A3
docker stop consumerApp-B1
docker stop consumerApp-B2
docker stop consumerApp-C1
docker stop redis-service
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
