- create Nestjs by cli
  - nest new order-service --package-manager pnpm
  - npx @nestjs/cli new order-service --package-manager pnpm

- create topic
  docker exec -it kafka kafka-topics --create \
   --topic order-created \
   --bootstrap-server localhost:9092 \
   --partitions 3 \
   --replication-factor 1

- verify topic
  docker exec -it kafka kafka-topics --describe \
   --topic order-created \
   --bootstrap-server localhost:9092
