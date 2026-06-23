# Phase 2: Kafka Fundamentals

**Thời gian:** 1 tuần  
**Mục tiêu:** Hiểu kiến trúc cơ bản của Kafka và cách hoạt động của Topic, Partition, Producer, Consumer Group

---

## 1. Concept - Khái Niệm Lý Thuyết

### 1.1. Kafka là gì?

Kafka là **distributed event streaming platform** - khác hoàn toàn với RabbitMQ (message broker).

**Mental Model quan trọng:**

```
RabbitMQ = Task Queue (xử lý xong → xóa)
Kafka    = Event Log (lưu mãi mãi → có thể replay)
```

### 1.2. Kiến Trúc Cốt Lõi

```
Producer → Topic → Partition → Consumer Group
```

#### **Topic**
- Giống như "kênh" hay "stream" của events
- Ví dụ: `order-created`, `payment-succeeded`, `user-registered`
- Mỗi topic có thể có nhiều partitions

#### **Partition**
- Topic được chia thành nhiều partitions (P0, P1, P2, ...)
- Mỗi partition là 1 **ordered, immutable sequence of messages**
- Messages trong cùng partition được guarantee ordering
- Messages trong khác partition KHÔNG guarantee ordering

**Tại sao cần Partition?**
- **Scalability:** Nhiều consumer có thể đọc song song từ các partitions khác nhau
- **Parallelism:** Tăng throughput
- **Ordering:** Đảm bảo ordering trong cùng partition

#### **Producer**
- Service publish events vào Kafka topic
- Quyết định message đi vào partition nào (via partition key hoặc round-robin)

#### **Consumer Group**
- Nhóm consumers cùng làm việc để xử lý 1 topic
- Mỗi partition chỉ được assigned cho 1 consumer trong group
- Nếu có consumer chết → partition được reassign (rebalance)

### 1.3. Offset

```
Partition 0:
[msg0] [msg1] [msg2] [msg3] [msg4] ...
  ^0     ^1     ^2     ^3     ^4
```

- **Offset** = vị trí của message trong partition (bắt đầu từ 0)
- Consumer track offset để biết đã đọc đến đâu
- Commit offset = lưu vị trí đã xử lý xong

### 1.4. So Sánh RabbitMQ vs Kafka

| Khía cạnh | RabbitMQ | Kafka |
|-----------|----------|-------|
| **Model** | Message Broker | Event Log |
| **Message** | Xóa sau khi consume | Lưu mãi (theo retention) |
| **Ordering** | Queue-level | Partition-level |
| **Replay** | ❌ Không thể | ✅ Có thể |
| **Use case** | Task processing, RPC | Event streaming, Analytics, CDC |
| **Scalability** | Medium | Very High |

---

## 2. Vấn Đề Thực Tế - Bài Toán Cần Giải Quyết

### Problem Statement:

Bạn có hệ thống **Order Service**. Khi user tạo đơn hàng, cần:

1. **Analytics Service:** Track số lượng đơn hàng theo thời gian
2. **Audit Service:** Lưu log hành động
3. **Notification Service:** Gửi email xác nhận

**❌ Cách làm SAI (RabbitMQ style):**

```
Order Service
      ↓
3 lần publish riêng lẻ:
  - analytics queue
  - audit queue  
  - notification queue
```

**Problems:**
- Nếu 1 queue fail → mất event
- Không thể replay
- Không thể thêm consumer mới (ví dụ: Recommendation Service)

**✅ Cách làm ĐÚNG (Kafka style):**

```
Order Service
      ↓
Publish 1 lần vào: order-created topic
      ↓
┌─────────┬──────────┬──────────────┐
│Analytics│  Audit   │ Notification │
└─────────┴──────────┴──────────────┘
```

**Benefits:**
- Publish 1 lần → nhiều consumers tự subscribe
- Có thể replay nếu cần
- Dễ dàng thêm consumer mới
- **Decoupling** hoàn toàn giữa producer và consumers

---

## 3. Sequence Diagram - Vẽ Flow

### 3.1. Happy Flow: Order Created

```mermaid
sequenceDiagram
    participant API as API Gateway
    participant OS as Order Service
    participant K as Kafka Topic<br/>order-created
    participant AN as Analytics Service
    participant AU as Audit Service
    participant NO as Notification Service

    API->>OS: POST /orders
    OS->>OS: Save order to DB
    OS->>K: Publish OrderCreated event
    Note over K: Partition 0, 1, 2

    par Parallel Consumption
        K->>AN: Consume (Analytics Group)
        K->>AU: Consume (Audit Group)
        K->>NO: Consume (Notification Group)
    end

    AN->>AN: Increment order count
    AU->>AU: Log event
    NO->>NO: Send email

    Note over AN,NO: Each service processes independently
```

### 3.2. Message Distribution to Partitions

```
Producer
    ↓
Topic: order-created (3 partitions)
    ↓
┌─────────────────────────────────┐
│ P0: [msg0, msg3, msg6, ...]     │
│ P1: [msg1, msg4, msg7, ...]     │
│ P2: [msg2, msg5, msg8, ...]     │
└─────────────────────────────────┘
    ↓
Consumer Group (3 consumers)
    ↓
┌─────────────────────────────────┐
│ C0 → reads P0                   │
│ C1 → reads P1                   │
│ C2 → reads P2                   │
└─────────────────────────────────┘
```

---

## 4. Code NestJS - Implementation

### 4.1. Setup Project Structure

```bash
apps/
├── api/                    # API Gateway
├── order-service/          # Producer
├── analytics-service/      # Consumer 1
├── audit-service/          # Consumer 2
└── notification-service/   # Consumer 3
```

### 4.2. Install Dependencies

```bash
cd apps/order-service
npm install --save @nestjs/microservices kafkajs
```

### 4.3. Order Service (Producer)

#### `apps/order-service/src/main.ts`

```typescript
import { NestFactory } from '@nestjs/core';
import { AppModule } from './app.module';
import { Transport, MicroserviceOptions } from '@nestjs/microservices';

async function bootstrap() {
  const app = await NestFactory.create(AppModule);

  // Setup Kafka microservice
  app.connectMicroservice<MicroserviceOptions>({
    transport: Transport.KAFKA,
    options: {
      client: {
        clientId: 'order-service',
        brokers: ['localhost:9092'],
      },
      consumer: {
        groupId: 'order-service-consumer',
      },
    },
  });

  await app.startAllMicroservices();
  await app.listen(3001);
  console.log('Order Service running on port 3001');
}
bootstrap();
```

#### `apps/order-service/src/orders/orders.module.ts`

```typescript
import { Module } from '@nestjs/common';
import { ClientsModule, Transport } from '@nestjs/microservices';
import { OrdersController } from './orders.controller';
import { OrdersService } from './orders.service';

@Module({
  imports: [
    ClientsModule.register([
      {
        name: 'KAFKA_SERVICE',
        transport: Transport.KAFKA,
        options: {
          client: {
            clientId: 'order-service-producer',
            brokers: ['localhost:9092'],
          },
          consumer: {
            groupId: 'order-service-consumer',
          },
        },
      },
    ]),
  ],
  controllers: [OrdersController],
  providers: [OrdersService],
})
export class OrdersModule {}
```

#### `apps/order-service/src/orders/orders.controller.ts`

```typescript
import { Controller, Post, Body } from '@nestjs/common';
import { OrdersService } from './orders.service';

export class CreateOrderDto {
  userId: string;
  productId: string;
  quantity: number;
  amount: number;
}

@Controller('orders')
export class OrdersController {
  constructor(private readonly ordersService: OrdersService) {}

  @Post()
  async createOrder(@Body() createOrderDto: CreateOrderDto) {
    const order = await this.ordersService.createOrder(createOrderDto);
    return {
      success: true,
      data: order,
    };
  }
}
```

#### `apps/order-service/src/orders/orders.service.ts`

```typescript
import { Injectable, Inject, OnModuleInit } from '@nestjs/common';
import { ClientKafka } from '@nestjs/microservices';
import { v4 as uuidv4 } from 'uuid';
import { CreateOrderDto } from './orders.controller';

interface Order {
  id: string;
  userId: string;
  productId: string;
  quantity: number;
  amount: number;
  status: string;
  createdAt: Date;
}

interface OrderCreatedEvent {
  eventId: string;
  eventType: string;
  timestamp: string;
  data: Order;
}

@Injectable()
export class OrdersService implements OnModuleInit {
  constructor(
    @Inject('KAFKA_SERVICE') private readonly kafkaClient: ClientKafka,
  ) {}

  async onModuleInit() {
    // Subscribe to Kafka topics if needed
    await this.kafkaClient.connect();
  }

  async createOrder(createOrderDto: CreateOrderDto): Promise<Order> {
    // 1. Save order to database (simulated)
    const order: Order = {
      id: uuidv4(),
      ...createOrderDto,
      status: 'CREATED',
      createdAt: new Date(),
    };

    console.log('💾 Order saved to DB:', order);

    // 2. Publish event to Kafka
    const event: OrderCreatedEvent = {
      eventId: uuidv4(),
      eventType: 'ORDER_CREATED',
      timestamp: new Date().toISOString(),
      data: order,
    };

    this.kafkaClient.emit('order-created', event);
    console.log('📤 Event published to Kafka:', event.eventType);

    return order;
  }
}
```

### 4.4. Analytics Service (Consumer)

#### `apps/analytics-service/src/main.ts`

```typescript
import { NestFactory } from '@nestjs/core';
import { AppModule } from './app.module';
import { Transport, MicroserviceOptions } from '@nestjs/microservices';

async function bootstrap() {
  const app = await NestFactory.createMicroservice<MicroserviceOptions>(
    AppModule,
    {
      transport: Transport.KAFKA,
      options: {
        client: {
          clientId: 'analytics-service',
          brokers: ['localhost:9092'],
        },
        consumer: {
          groupId: 'analytics-consumer-group',
        },
      },
    },
  );

  await app.listen();
  console.log('📊 Analytics Service is listening...');
}
bootstrap();
```

#### `apps/analytics-service/src/analytics/analytics.controller.ts`

```typescript
import { Controller } from '@nestjs/common';
import { EventPattern, Payload } from '@nestjs/microservices';

interface OrderCreatedEvent {
  eventId: string;
  eventType: string;
  timestamp: string;
  data: {
    id: string;
    userId: string;
    amount: number;
  };
}

@Controller()
export class AnalyticsController {
  private orderCount = 0;
  private totalRevenue = 0;

  @EventPattern('order-created')
  async handleOrderCreated(@Payload() event: OrderCreatedEvent) {
    console.log('📊 [Analytics] Received event:', event.eventId);

    // Update analytics
    this.orderCount++;
    this.totalRevenue += event.data.amount;

    console.log(`📊 Total Orders: ${this.orderCount}`);
    console.log(`💰 Total Revenue: $${this.totalRevenue}`);
  }
}
```

### 4.5. Audit Service (Consumer)

#### `apps/audit-service/src/main.ts`

```typescript
import { NestFactory } from '@nestjs/core';
import { AppModule } from './app.module';
import { Transport, MicroserviceOptions } from '@nestjs/microservices';

async function bootstrap() {
  const app = await NestFactory.createMicroservice<MicroserviceOptions>(
    AppModule,
    {
      transport: Transport.KAFKA,
      options: {
        client: {
          clientId: 'audit-service',
          brokers: ['localhost:9092'],
        },
        consumer: {
          groupId: 'audit-consumer-group',
        },
      },
    },
  );

  await app.listen();
  console.log('📝 Audit Service is listening...');
}
bootstrap();
```

#### `apps/audit-service/src/audit/audit.controller.ts`

```typescript
import { Controller } from '@nestjs/common';
import { EventPattern, Payload } from '@nestjs/microservices';

interface OrderCreatedEvent {
  eventId: string;
  eventType: string;
  timestamp: string;
  data: any;
}

@Controller()
export class AuditController {
  @EventPattern('order-created')
  async handleOrderCreated(@Payload() event: OrderCreatedEvent) {
    console.log('📝 [Audit] Logging event:', event.eventId);

    // Save to audit log (simulated)
    const auditLog = {
      eventId: event.eventId,
      eventType: event.eventType,
      timestamp: event.timestamp,
      action: 'ORDER_CREATED',
      userId: event.data.userId,
      orderId: event.data.id,
    };

    console.log('📝 Audit log saved:', auditLog);
  }
}
```

### 4.6. Notification Service (Consumer)

#### `apps/notification-service/src/main.ts`

```typescript
import { NestFactory } from '@nestjs/core';
import { AppModule } from './app.module';
import { Transport, MicroserviceOptions } from '@nestjs/microservices';

async function bootstrap() {
  const app = await NestFactory.createMicroservice<MicroserviceOptions>(
    AppModule,
    {
      transport: Transport.KAFKA,
      options: {
        client: {
          clientId: 'notification-service',
          brokers: ['localhost:9092'],
        },
        consumer: {
          groupId: 'notification-consumer-group',
        },
      },
    },
  );

  await app.listen();
  console.log('📧 Notification Service is listening...');
}
bootstrap();
```

#### `apps/notification-service/src/notification/notification.controller.ts`

```typescript
import { Controller } from '@nestjs/common';
import { EventPattern, Payload } from '@nestjs/microservices';

interface OrderCreatedEvent {
  eventId: string;
  eventType: string;
  timestamp: string;
  data: {
    id: string;
    userId: string;
    amount: number;
  };
}

@Controller()
export class NotificationController {
  @EventPattern('order-created')
  async handleOrderCreated(@Payload() event: OrderCreatedEvent) {
    console.log('📧 [Notification] Sending email for order:', event.data.id);

    // Send email (simulated)
    const email = {
      to: `user-${event.data.userId}@example.com`,
      subject: 'Order Confirmation',
      body: `Your order ${event.data.id} has been created. Amount: $${event.data.amount}`,
    };

    console.log('📧 Email sent:', email);
  }
}
```

---

## 5. Docker - Infrastructure Setup

### 5.1. `docker-compose.yml`

```yaml
version: '3.8'

services:
  zookeeper:
    image: confluentinc/cp-zookeeper:7.5.0
    container_name: zookeeper
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181
      ZOOKEEPER_TICK_TIME: 2000
    ports:
      - "2181:2181"

  kafka:
    image: confluentinc/cp-kafka:7.5.0
    container_name: kafka
    depends_on:
      - zookeeper
    ports:
      - "9092:9092"
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 1
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1

  kafka-ui:
    image: provectuslabs/kafka-ui:latest
    container_name: kafka-ui
    depends_on:
      - kafka
    ports:
      - "8080:8080"
    environment:
      KAFKA_CLUSTERS_0_NAME: local
      KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS: kafka:9092
      KAFKA_CLUSTERS_0_ZOOKEEPER: zookeeper:2181
```

### 5.2. Start Kafka

```bash
docker-compose up -d
```

**Check Kafka UI:**
```
http://localhost:8080
```

### 5.3. Create Topic với 3 Partitions

```bash
docker exec -it kafka kafka-topics --create \
  --topic order-created \
  --bootstrap-server localhost:9092 \
  --partitions 3 \
  --replication-factor 1
```

**Verify:**
```bash
docker exec -it kafka kafka-topics --describe \
  --topic order-created \
  --bootstrap-server localhost:9092
```

**Output:**
```
Topic: order-created	PartitionCount: 3	ReplicationFactor: 1
	Topic: order-created	Partition: 0	Leader: 1	Replicas: 1	Isr: 1
	Topic: order-created	Partition: 1	Leader: 1	Replicas: 1	Isr: 1
	Topic: order-created	Partition: 2	Leader: 1	Replicas: 1	Isr: 1
```

---

## 6. Practice - Bài Tập Thực Hành

### 6.1. Chạy Toàn Bộ Services

**Terminal 1: Order Service**
```bash
cd apps/order-service
npm run start:dev
```

**Terminal 2: Analytics Service**
```bash
cd apps/analytics-service
npm run start:dev
```

**Terminal 3: Audit Service**
```bash
cd apps/audit-service
npm run start:dev
```

**Terminal 4: Notification Service**
```bash
cd apps/notification-service
npm run start:dev
```

### 6.2. Test: Tạo Order

```bash
curl -X POST http://localhost:3001/orders \
  -H "Content-Type: application/json" \
  -d '{
    "userId": "user-123",
    "productId": "product-456",
    "quantity": 2,
    "amount": 99.99
  }'
```

**Quan sát logs:**

```
# Order Service
💾 Order saved to DB: {...}
📤 Event published to Kafka: ORDER_CREATED

# Analytics Service
📊 [Analytics] Received event: abc-123
📊 Total Orders: 1
💰 Total Revenue: $99.99

# Audit Service
📝 [Audit] Logging event: abc-123
📝 Audit log saved: {...}

# Notification Service
📧 [Notification] Sending email for order: ...
📧 Email sent: {...}
```

### 6.3. Publish Nhiều Messages

```bash
for i in {1..10}; do
  curl -X POST http://localhost:3001/orders \
    -H "Content-Type: application/json" \
    -d "{
      \"userId\": \"user-$i\",
      \"productId\": \"product-$i\",
      \"quantity\": 1,
      \"amount\": 50
    }"
  sleep 0.5
done
```

### 6.4. Quan Sát Kafka UI

1. Mở: http://localhost:8080
2. Click vào topic: **order-created**
3. Quan sát:
   - **Messages** distributed across 3 partitions
   - Partition 0, 1, 2 đều có messages

**Câu hỏi:**
- Messages được phân bổ như thế nào?
- Partition nào có nhiều messages nhất?

---

## 7. Edge Cases Production - Các Vấn Đề Thực Tế

### 7.1. Message Ordering

**Problem:**

```javascript
// Order Service publish:
OrderCreated (orderId: 123)
OrderUpdated (orderId: 123)
OrderCancelled (orderId: 123)

// Consumer nhận được:
OrderCreated → P0
OrderCancelled → P1  // ❌ Nhận trước OrderUpdated
OrderUpdated → P2
```

**Solution:** Sử dụng **partition key** (Phase 3)

### 7.2. Consumer Lag

**Problem:**
- Producer publish 1000 msg/s
- Consumer chỉ xử lý được 100 msg/s
- → **Consumer lag** tăng dần

**Check lag:**
```bash
docker exec -it kafka kafka-consumer-groups --bootstrap-server localhost:9092 \
  --describe --group analytics-consumer-group
```

**Output:**
```
GROUP               TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG
analytics-group     order-created   0          50              100             50
analytics-group     order-created   1          30              80              50
analytics-group     order-created   2          40              90              50
```

**Solutions:**
- Scale consumers (thêm consumer trong group)
- Tối ưu logic xử lý
- Tăng số partitions

### 7.3. Rebalance Gây Downtime

**Problem:**
```
3 consumers đang chạy
→ 1 consumer crash
→ Kafka trigger rebalance
→ Tất cả consumers STOP consuming trong 10-30s
→ Downtime
```

**Solutions:**
- Tăng `session.timeout.ms`
- Tăng `max.poll.interval.ms`
- Health check consumer properly

### 7.4. Duplicate Messages (At Least Once)

**Problem:**

```
Consumer consume message
→ Process OK
→ Trước khi commit offset → crash
→ Restart → consume lại message
→ Duplicate!
```

**Solution:**
Implement **Idempotency** (Phase 8)

### 7.5. Kafka Broker Down

**Problem:**
```
Kafka broker down
→ Producer không publish được
→ Events bị mất
```

**Solution:**
- Kafka cluster với replication (production setup)
- Producer retry mechanism
- **Outbox Pattern** (Phase 9)

---

## 8. Refactor Lên Senior Level - Code Như Senior

### 8.1. Extract Event Schema

#### `libs/shared/src/events/order-created.event.ts`

```typescript
export class OrderCreatedEvent {
  eventId: string;
  eventType: 'ORDER_CREATED';
  version: string;
  timestamp: string;
  source: string;
  data: {
    orderId: string;
    userId: string;
    productId: string;
    quantity: number;
    amount: number;
    status: string;
    createdAt: string;
  };
  metadata?: {
    correlationId?: string;
    causationId?: string;
  };
}
```

### 8.2. Add Event Builder

#### `libs/shared/src/events/event.builder.ts`

```typescript
import { v4 as uuidv4 } from 'uuid';
import { OrderCreatedEvent } from './order-created.event';

export class EventBuilder {
  static buildOrderCreatedEvent(
    order: any,
    correlationId?: string,
  ): OrderCreatedEvent {
    return {
      eventId: uuidv4(),
      eventType: 'ORDER_CREATED',
      version: '1.0.0',
      timestamp: new Date().toISOString(),
      source: 'order-service',
      data: {
        orderId: order.id,
        userId: order.userId,
        productId: order.productId,
        quantity: order.quantity,
        amount: order.amount,
        status: order.status,
        createdAt: order.createdAt.toISOString(),
      },
      metadata: {
        correlationId: correlationId || uuidv4(),
      },
    };
  }
}
```

### 8.3. Add Event Publisher Service

#### `apps/order-service/src/events/event-publisher.service.ts`

```typescript
import { Injectable, Inject, OnModuleInit, OnModuleDestroy } from '@nestjs/common';
import { ClientKafka } from '@nestjs/microservices';

@Injectable()
export class EventPublisherService implements OnModuleInit, OnModuleDestroy {
  constructor(
    @Inject('KAFKA_SERVICE') private readonly kafkaClient: ClientKafka,
  ) {}

  async onModuleInit() {
    await this.kafkaClient.connect();
  }

  async onModuleDestroy() {
    await this.kafkaClient.close();
  }

  async publish<T>(topic: string, event: T): Promise<void> {
    try {
      this.kafkaClient.emit(topic, event);
      console.log(`✅ Event published to ${topic}:`, event);
    } catch (error) {
      console.error(`❌ Failed to publish event to ${topic}:`, error);
      throw error;
    }
  }
}
```

### 8.4. Add Structured Logging

```typescript
import { Injectable, Logger } from '@nestjs/common';

@Injectable()
export class OrdersService {
  private readonly logger = new Logger(OrdersService.name);

  async createOrder(createOrderDto: CreateOrderDto): Promise<Order> {
    const correlationId = uuidv4();

    this.logger.log({
      message: 'Creating order',
      correlationId,
      userId: createOrderDto.userId,
    });

    const order = { /* ... */ };

    this.logger.log({
      message: 'Order created',
      correlationId,
      orderId: order.id,
    });

    return order;
  }
}
```

### 8.5. Add Config Module

#### `apps/order-service/src/config/kafka.config.ts`

```typescript
export const kafkaConfig = {
  client: {
    clientId: process.env.KAFKA_CLIENT_ID || 'order-service',
    brokers: (process.env.KAFKA_BROKERS || 'localhost:9092').split(','),
  },
  consumer: {
    groupId: process.env.KAFKA_CONSUMER_GROUP || 'order-service-consumer',
    sessionTimeout: 30000,
    heartbeatInterval: 3000,
  },
  producer: {
    allowAutoTopicCreation: false,
    retry: {
      retries: 3,
      initialRetryTime: 100,
    },
  },
};
```

### 8.6. Add Health Check

```typescript
import { Injectable } from '@nestjs/common';
import { HealthIndicator, HealthIndicatorResult, HealthCheckError } from '@nestjs/terminus';
import { ClientKafka } from '@nestjs/microservices';

@Injectable()
export class KafkaHealthIndicator extends HealthIndicator {
  constructor(private readonly kafkaClient: ClientKafka) {
    super();
  }

  async isHealthy(key: string): Promise<HealthIndicatorResult> {
    try {
      // Check if Kafka client is connected
      const isConnected = true; // Implement actual check
      
      if (isConnected) {
        return this.getStatus(key, true);
      }
      
      throw new HealthCheckError('Kafka is not connected', {});
    } catch (error) {
      throw new HealthCheckError('Kafka health check failed', error);
    }
  }
}
```

---

## 9. Phỏng Vấn Thường Hỏi Gì - Interview Prep

### Q1: Kafka khác RabbitMQ như thế nào?

**Answer:**

| Aspect | RabbitMQ | Kafka |
|--------|----------|-------|
| **Model** | Message Broker | Distributed Event Log |
| **Persistence** | Xóa sau khi consume | Lưu theo retention (mặc định 7 ngày) |
| **Ordering** | Queue-level | Partition-level |
| **Replay** | Không thể | Có thể replay từ offset bất kỳ |
| **Scalability** | Medium (message/s) | Very High (millions msg/s) |
| **Use Case** | Task queue, RPC | Event streaming, Analytics, CDC |

**Khi nào dùng RabbitMQ:**
- Task processing (send email, resize image)
- RPC patterns
- Simple pub/sub

**Khi nào dùng Kafka:**
- Event sourcing
- Audit log
- Analytics pipeline
- CDC (Change Data Capture)
- Real-time processing

---

### Q2: Partition trong Kafka là gì? Tại sao cần Partition?

**Answer:**

**Partition** là cách Kafka chia topic thành nhiều phần nhỏ hơn để:

1. **Scalability:**
   - 1 topic có 10 partitions → 10 consumers có thể đọc song song
   - Tăng throughput

2. **Ordering Guarantee:**
   - Messages trong cùng partition được guarantee ordering
   - Messages trong khác partition KHÔNG guarantee ordering

3. **Parallelism:**
   - Nhiều consumers có thể xử lý cùng lúc

**Example:**

```
Topic: order-created (3 partitions)

P0: [msg0, msg3, msg6] → Consumer C0
P1: [msg1, msg4, msg7] → Consumer C1
P2: [msg2, msg5, msg8] → Consumer C2
```

**Trade-off:**
- Nhiều partitions = Scalability cao, nhưng ordering phức tạp hơn
- Ít partitions = Ordering đơn giản, nhưng scalability thấp

---

### Q3: Consumer Group là gì? Tại sao cần?

**Answer:**

**Consumer Group** = nhóm consumers cùng làm việc để xử lý 1 topic.

**Rules:**
- Mỗi partition chỉ được assigned cho 1 consumer trong group
- Nếu consumer crash → partition được reassign (rebalance)
- Nhiều groups khác nhau có thể consume cùng 1 topic

**Example:**

```
Topic: order-created (3 partitions)

Group A (Analytics):
  C1 → P0
  C2 → P1
  C3 → P2

Group B (Audit):
  C4 → P0, P1, P2  (1 consumer xử lý cả 3 partitions)

Group C (Notification):
  C5 → P0
  C6 → P1
  C7 → P2
```

**Benefits:**
- **Scalability:** Thêm consumers để tăng throughput
- **Fault Tolerance:** Consumer crash → partition được reassign
- **Decoupling:** Nhiều teams có thể consume cùng topic độc lập

---

### Q4: Offset là gì? Commit offset là gì?

**Answer:**

**Offset** = vị trí của message trong partition (bắt đầu từ 0).

```
Partition 0:
[msg0] [msg1] [msg2] [msg3] [msg4]
  ^0     ^1     ^2     ^3     ^4
```

**Commit offset** = consumer lưu vị trí đã xử lý xong.

**Flow:**

```
1. Consumer đọc message offset 0
2. Xử lý message
3. Commit offset 0
4. Consumer đọc tiếp offset 1
```

**Nếu không commit:**
```
1. Consumer đọc offset 0
2. Xử lý OK
3. CRASH (trước khi commit)
4. Restart → đọc lại offset 0 → Duplicate!
```

**2 cách commit:**
- **Auto Commit:** Nguy hiểm (có thể mất message)
- **Manual Commit:** An toàn (Phase 5 sẽ học sâu)

---

### Q5: Làm thế nào để scale Kafka consumers?

**Answer:**

**Cách 1: Scale consumers trong cùng group**

```
Before:
Topic (3 partitions) → 1 consumer

After:
Topic (3 partitions) → 3 consumers (mỗi consumer 1 partition)

Result: 3x throughput
```

**Lưu ý:**
- Số consumers > số partitions → 1 số consumers sẽ IDLE
- Best practice: số consumers = số partitions

**Cách 2: Tăng số partitions**

```bash
kafka-topics --alter \
  --topic order-created \
  --partitions 10
```

Sau đó scale consumers lên 10.

**Cách 3: Tối ưu logic xử lý**

```typescript
// ❌ Slow
async handleEvent(event) {
  await heavyProcessing(event); // 5s
}

// ✅ Fast
async handleEvent(event) {
  await fastProcessing(event); // 100ms
  await publishToAnotherWorker(event); // Offload heavy work
}
```

---

### Q6: Kafka có guarantee ordering không?

**Answer:**

**YES, nhưng chỉ trong cùng partition.**

**✅ Ordering guarantee:**

```
Producer publish với cùng key:
  OrderCreated (key: order-123) → P0
  OrderUpdated (key: order-123) → P0
  OrderCancelled (key: order-123) → P0

Consumer đọc P0:
  OrderCreated → OrderUpdated → OrderCancelled
  (Đúng thứ tự)
```

**❌ KHÔNG guarantee ordering giữa các partitions:**

```
Producer publish không key (round-robin):
  OrderCreated → P0
  OrderUpdated → P1
  OrderCancelled → P2

Consumer có thể nhận:
  OrderCancelled → OrderCreated → OrderUpdated
  (Sai thứ tự)
```

**Best Practice:**
- **Cần ordering:** Dùng partition key (userId, orderId, ...)
- **Không cần ordering:** Round-robin (default)

---

### Q7: Điều gì xảy ra khi consumer crash?

**Answer:**

**Scenario:**

```
Topic (3 partitions)
Consumer Group: C1, C2, C3

C1 → P0
C2 → P1
C3 → P2

→ C2 CRASH
```

**Flow:**

1. **Kafka detect consumer crash** (sau `session.timeout.ms`, mặc định 10s)
2. **Trigger rebalance**
   - Tất cả consumers STOP consuming
   - Kafka reassign partitions
3. **New assignment:**
   ```
   C1 → P0, P1
   C3 → P2
   ```
4. **Resume consuming** từ last committed offset

**Trade-offs:**
- **Pros:** Fault tolerance, automatic recovery
- **Cons:** Downtime trong quá trình rebalance (10-30s)

**How to minimize downtime:**
- Tăng `session.timeout.ms` (nhưng slow detection)
- Static membership (Kafka 2.3+)
- Incremental cooperative rebalance (Kafka 2.4+)

---

## 10. Bài Tập Mở Rộng - Advanced Exercises

### Exercise 1: Implement Multiple Consumer Groups

**Goal:** Tạo thêm 1 consumer group mới (`reporting-consumer-group`) để consume cùng topic `order-created`.

**Requirements:**
1. Tạo `apps/reporting-service`
2. Consumer group: `reporting-consumer-group`
3. Log: "📈 [Reporting] Processing order: {orderId}"
4. Verify: 4 services cùng nhận events

**Expected Output:**

```
📊 [Analytics] Received event
📝 [Audit] Received event
📧 [Notification] Received event
📈 [Reporting] Received event
```

---

### Exercise 2: Monitor Consumer Lag

**Goal:** Monitor consumer lag và alert khi lag > 100 messages.

**Requirements:**
1. Viết script check lag:
   ```bash
   kafka-consumer-groups --describe --group analytics-consumer-group
   ```
2. Parse output và tính tổng lag
3. Alert nếu `totalLag > 100`

**Hint:**

```typescript
async function checkConsumerLag() {
  const { stdout } = await exec('kafka-consumer-groups --describe ...');
  const lag = parseLag(stdout);
  
  if (lag > 100) {
    console.error('⚠️ Consumer lag too high:', lag);
  }
}
```

---

### Exercise 3: Implement Graceful Shutdown

**Goal:** Khi stop consumer service, phải commit offset trước khi thoát.

**Requirements:**
1. Listen `SIGTERM`, `SIGINT`
2. Stop consuming
3. Commit offset
4. Close Kafka connection
5. Exit process

**Hint:**

```typescript
process.on('SIGTERM', async () => {
  console.log('⏸️ Graceful shutdown...');
  await kafkaClient.close();
  process.exit(0);
});
```

---

### Exercise 4: Implement Health Check Endpoint

**Goal:** Tạo `/health` endpoint check Kafka connection.

**Requirements:**
1. GET `/health` → `{ status: 'up', kafka: 'connected' }`
2. Nếu Kafka down → `{ status: 'down', kafka: 'disconnected' }`

**Hint:**

```typescript
@Get('health')
async health() {
  const kafkaConnected = await this.kafkaClient.isConnected();
  return {
    status: kafkaConnected ? 'up' : 'down',
    kafka: kafkaConnected ? 'connected' : 'disconnected',
  };
}
```

---

### Exercise 5: Visualize Message Distribution

**Goal:** Log partition distribution để hiểu cách Kafka phân phối messages.

**Requirements:**
1. Publish 100 messages
2. Log: partition ID cho mỗi message
3. Count: số messages / partition
4. Verify: distribution gần như đều nhau (round-robin)

**Expected Output:**

```
Partition 0: 34 messages
Partition 1: 33 messages
Partition 2: 33 messages
```

---

### Exercise 6: Implement Retry Logic

**Goal:** Nếu consumer xử lý failed → retry 3 lần.

**Requirements:**
1. Random throw error: `if (Math.random() > 0.7) throw new Error()`
2. Retry max 3 lần
3. Nếu vẫn fail → log error và skip message (Phase 7 sẽ học DLQ)

**Hint:**

```typescript
let retries = 0;
while (retries < 3) {
  try {
    await process(event);
    break;
  } catch (error) {
    retries++;
    console.error(`❌ Retry ${retries}/3`);
  }
}
```

---

## Summary

**Đã học:**
- ✅ Kafka architecture: Topic, Partition, Producer, Consumer Group
- ✅ Setup Kafka với Docker
- ✅ Implement Producer (Order Service)
- ✅ Implement 3 Consumers (Analytics, Audit, Notification)
- ✅ Quan sát message distribution
- ✅ Hiểu về offset và consumer group

**Key Takeaways:**
- Kafka = Distributed Event Log (khác hoàn toàn RabbitMQ)
- Partition = Scalability + Ordering guarantee
- Consumer Group = Multiple consumers cùng xử lý 1 topic
- Offset = Vị trí message trong partition

**Next Phase:**
📌 **Phase 3: Partitioning & Ordering** - Hiểu cách guarantee ordering với partition key

---

## Resources

**Official Docs:**
- https://kafka.apache.org/documentation/
- https://docs.nestjs.com/microservices/kafka

**Tools:**
- Kafka UI: http://localhost:8080
- Kafka CLI: `kafka-topics`, `kafka-consumer-groups`

**Further Reading:**
- [Kafka: The Definitive Guide](https://www.confluent.io/resources/kafka-the-definitive-guide/)
- [Designing Event-Driven Systems](https://www.confluent.io/designing-event-driven-systems/)
