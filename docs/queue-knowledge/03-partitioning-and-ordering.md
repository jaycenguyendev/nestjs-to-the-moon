# Phase 3: Partitioning & Ordering

**Thời gian:** 1 tuần  
**Mục tiêu:** Hiểu ordering guarantee trong Kafka và cách sử dụng partition key

---

## 1. Concept - Khái Niệm Lý Thuyết

### 1.1. Ordering Problem trong Distributed Systems

**Câu hỏi căn bản:**
> Làm thế nào để đảm bảo events của cùng 1 user được xử lý theo đúng thứ tự?

**Ví dụ thực tế:**

```
User123 thực hiện:
t=0ms:  Create Order    → OrderCreated
t=100ms: Pay Order       → OrderPaid
t=200ms: Cancel Order    → OrderCancelled
```

**❌ Nếu không có ordering guarantee:**

```
Consumer nhận được:
1. OrderCancelled (từ Partition 2)
2. OrderCreated   (từ Partition 0)
3. OrderPaid      (từ Partition 1)

→ State machine bị break!
```

### 1.2. Kafka Ordering Guarantee

**Rule cơ bản:**
```
Kafka ONLY guarantees ordering WITHIN a partition
Kafka DOES NOT guarantee ordering ACROSS partitions
```

**Minh họa:**

```
Topic: order-events (3 partitions)

Partition 0: [msg0, msg3, msg6] → Guaranteed Order ✅
Partition 1: [msg1, msg4, msg7] → Guaranteed Order ✅
Partition 2: [msg2, msg5, msg8] → Guaranteed Order ✅

Across partitions: ❌ NO Guarantee
```

### 1.3. Partition Key - Giải Pháp

**Partition Key** = giá trị dùng để quyết định message đi vào partition nào.

**Hashing Algorithm:**

```javascript
partitionId = hash(key) % numberOfPartitions
```

**Ví dụ:**

```javascript
// key = "user-123"
hash("user-123") = 98765
98765 % 3 = 0
→ Message đi vào Partition 0

// key = "user-456"  
hash("user-456") = 12345
12345 % 3 = 0
→ Message cũng đi vào Partition 0

// key = "user-789"
hash("user-789") = 55555
55555 % 3 = 2
→ Message đi vào Partition 2
```

**Guarantee:**
```
Tất cả messages với CÙNG KEY → CÙNG PARTITION → GUARANTEED ORDER
```

### 1.4. Mental Model

**Round Robin (No Key):**
```
Producer
    ↓
[msg1] → P0
[msg2] → P1
[msg3] → P2
[msg4] → P0
[msg5] → P1

→ Fast, Balanced
→ NO Ordering
```

**Partition Key (With Key):**
```
Producer
    ↓
[msg1, key=A] → P0
[msg2, key=A] → P0  (same key → same partition)
[msg3, key=B] → P1
[msg4, key=A] → P0  (same key → same partition)
[msg5, key=B] → P1

→ Ordering per key ✅
→ Có thể bị key skew (hot partition)
```

---

## 2. Vấn Đề Thực Tế - Bài Toán Cần Giải Quyết

### Problem Statement:

Bạn đang build **Order Service** với flow:

```
User tạo order:
1. OrderCreated
2. OrderPaid
3. OrderShipped
4. OrderDelivered
```

**Requirements:**
- Events của **cùng 1 order** phải được xử lý **theo đúng thứ tự**
- Events của **khác order** có thể xử lý song song

**❌ Cách làm SAI (No Partition Key):**

```typescript
// Producer
await this.kafkaClient.emit('order-events', {
  orderId: '123',
  eventType: 'OrderCreated',
});

await this.kafkaClient.emit('order-events', {
  orderId: '123',
  eventType: 'OrderPaid',
});

await this.kafkaClient.emit('order-events', {
  orderId: '123',
  eventType: 'OrderShipped',
});
```

**Result:**
```
OrderCreated  → P1
OrderPaid     → P0  (khác partition!)
OrderShipped  → P2  (khác partition!)

Consumer có thể nhận:
OrderShipped → OrderPaid → OrderCreated ❌
```

**✅ Cách làm ĐÚNG (With Partition Key):**

```typescript
// Producer với key = orderId
await this.kafkaClient.emit('order-events', {
  key: '123',  // ← Partition Key
  value: {
    orderId: '123',
    eventType: 'OrderCreated',
  },
});

await this.kafkaClient.emit('order-events', {
  key: '123',  // ← Same key
  value: {
    orderId: '123',
    eventType: 'OrderPaid',
  },
});

await this.kafkaClient.emit('order-events', {
  key: '123',  // ← Same key
  value: {
    orderId: '123',
    eventType: 'OrderShipped',
  },
});
```

**Result:**
```
All messages với key='123' → CÙNG PARTITION (ví dụ P1)

P1: [OrderCreated, OrderPaid, OrderShipped]
    
Consumer nhận theo thứ tự:
OrderCreated → OrderPaid → OrderShipped ✅
```

---

## 3. Sequence Diagram - Vẽ Flow

### 3.1. Without Partition Key (Wrong)

```mermaid
sequenceDiagram
    participant P as Producer
    participant K as Kafka Topic<br/>(3 partitions)
    participant C as Consumer

    Note over P: User 123 creates order
    P->>K: OrderCreated (no key)
    Note over K: Round-robin → P0
    
    Note over P: User 123 pays
    P->>K: OrderPaid (no key)
    Note over K: Round-robin → P1
    
    Note over P: User 123 ships
    P->>K: OrderShipped (no key)
    Note over K: Round-robin → P2
    
    Note over K: Messages in different partitions!
    
    K->>C: OrderShipped (from P2)
    K->>C: OrderCreated (from P0)
    K->>C: OrderPaid (from P1)
    
    Note over C: ❌ Wrong Order!
```

### 3.2. With Partition Key (Correct)

```mermaid
sequenceDiagram
    participant P as Producer
    participant K as Kafka Topic<br/>(3 partitions)
    participant C as Consumer

    Note over P: User 123 creates order
    P->>K: OrderCreated (key=123)
    Note over K: hash(123) % 3 = 1 → P1
    
    Note over P: User 123 pays
    P->>K: OrderPaid (key=123)
    Note over K: hash(123) % 3 = 1 → P1
    
    Note over P: User 123 ships
    P->>K: OrderShipped (key=123)
    Note over K: hash(123) % 3 = 1 → P1
    
    Note over K: All messages in P1
    
    K->>C: OrderCreated (from P1)
    K->>C: OrderPaid (from P1)
    K->>C: OrderShipped (from P1)
    
    Note over C: ✅ Correct Order!
```

### 3.3. Multiple Users with Partition Key

```
User 123:
  OrderCreated  (key=123) → hash % 3 = 1 → P1
  OrderPaid     (key=123) → hash % 3 = 1 → P1
  OrderShipped  (key=123) → hash % 3 = 1 → P1

User 456:
  OrderCreated  (key=456) → hash % 3 = 0 → P0
  OrderPaid     (key=456) → hash % 3 = 0 → P0
  OrderCancelled(key=456) → hash % 3 = 0 → P0

User 789:
  OrderCreated  (key=789) → hash % 3 = 2 → P2
  OrderPaid     (key=789) → hash % 3 = 2 → P2

Result:
  P0: [User456 events in order] ✅
  P1: [User123 events in order] ✅
  P2: [User789 events in order] ✅
```

---

## 4. Code NestJS - Implementation

### 4.1. Update Order Service (Producer)

#### `apps/order-service/src/orders/orders.service.ts`

```typescript
import { Injectable, Inject, OnModuleInit } from '@nestjs/common';
import { ClientKafka } from '@nestjs/microservices';
import { v4 as uuidv4 } from 'uuid';

interface Order {
  id: string;
  userId: string;
  productId: string;
  amount: number;
  status: string;
}

@Injectable()
export class OrdersService implements OnModuleInit {
  constructor(
    @Inject('KAFKA_SERVICE') private readonly kafkaClient: ClientKafka,
  ) {}

  async onModuleInit() {
    await this.kafkaClient.connect();
  }

  async createOrder(userId: string, productId: string, amount: number) {
    const orderId = uuidv4();
    
    console.log(`\n🆕 [${orderId}] Creating order for user ${userId}`);
    
    // Event 1: OrderCreated
    await this.publishEvent(orderId, 'OrderCreated', {
      orderId,
      userId,
      productId,
      amount,
      status: 'CREATED',
    });
    
    // Simulate delay
    await this.sleep(100);
    
    // Event 2: OrderPaid
    await this.publishEvent(orderId, 'OrderPaid', {
      orderId,
      userId,
      amount,
      status: 'PAID',
    });
    
    // Simulate delay
    await this.sleep(100);
    
    // Event 3: OrderShipped
    await this.publishEvent(orderId, 'OrderShipped', {
      orderId,
      userId,
      status: 'SHIPPED',
    });
    
    return { orderId, status: 'PROCESSING' };
  }

  private async publishEvent(
    orderId: string,
    eventType: string,
    data: any,
  ): Promise<void> {
    const event = {
      eventId: uuidv4(),
      eventType,
      timestamp: new Date().toISOString(),
      data,
    };

    // ✅ CRITICAL: Use orderId as partition key
    this.kafkaClient.emit('order-events', {
      key: orderId,  // ← Partition Key
      value: event,
    });

    console.log(`📤 [${orderId}] Published ${eventType} with key=${orderId}`);
  }

  private sleep(ms: number): Promise<void> {
    return new Promise((resolve) => setTimeout(resolve, ms));
  }
}
```

#### `apps/order-service/src/orders/orders.controller.ts`

```typescript
import { Controller, Post, Body } from '@nestjs/common';
import { OrdersService } from './orders.service';

export class CreateOrderDto {
  userId: string;
  productId: string;
  amount: number;
}

@Controller('orders')
export class OrdersController {
  constructor(private readonly ordersService: OrdersService) {}

  @Post()
  async createOrder(@Body() dto: CreateOrderDto) {
    const result = await this.ordersService.createOrder(
      dto.userId,
      dto.productId,
      dto.amount,
    );
    
    return {
      success: true,
      data: result,
    };
  }
}
```

### 4.2. Update Order Processor (Consumer)

#### `apps/order-processor/src/main.ts`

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
          clientId: 'order-processor',
          brokers: ['localhost:9092'],
        },
        consumer: {
          groupId: 'order-processor-group',
        },
      },
    },
  );

  await app.listen();
  console.log('🎯 Order Processor is listening...');
}
bootstrap();
```

#### `apps/order-processor/src/order-processor.controller.ts`

```typescript
import { Controller } from '@nestjs/common';
import { EventPattern, Payload, Ctx, KafkaContext } from '@nestjs/microservices';

interface OrderEvent {
  eventId: string;
  eventType: string;
  timestamp: string;
  data: {
    orderId: string;
    userId: string;
    status: string;
  };
}

@Controller()
export class OrderProcessorController {
  // In-memory state (for demo)
  private orderStates = new Map<string, string>();

  @EventPattern('order-events')
  async handleOrderEvent(
    @Payload() event: OrderEvent,
    @Ctx() context: KafkaContext,
  ) {
    const { orderId, status } = event.data;
    const { partition, offset } = context.getMessage();

    console.log(
      `🎯 [${orderId}] ${event.eventType} | Partition=${partition} Offset=${offset}`,
    );

    // Update state
    this.orderStates.set(orderId, status);

    // Validate state transitions
    this.validateStateTransition(orderId, event.eventType);
  }

  private validateStateTransition(orderId: string, eventType: string) {
    const expectedSequence = ['OrderCreated', 'OrderPaid', 'OrderShipped'];
    
    // Simple validation (in production, use proper state machine)
    console.log(`   Current state: ${this.orderStates.get(orderId)}`);
  }
}
```

---

## 5. Docker - Infrastructure Setup

Docker setup giống Phase 2, nhưng cần verify topic có 3 partitions:

```bash
docker exec -it kafka kafka-topics --describe \
  --topic order-events \
  --bootstrap-server localhost:9092
```

**Expected:**
```
Topic: order-events	PartitionCount: 3	ReplicationFactor: 1
```

Nếu chưa có topic:

```bash
docker exec -it kafka kafka-topics --create \
  --topic order-events \
  --bootstrap-server localhost:9092 \
  --partitions 3 \
  --replication-factor 1
```

---

## 6. Practice - Bài Tập Thực Hành

### Practice 1: Verify Partition Key Works

**Step 1: Chạy services**

```bash
# Terminal 1
cd apps/order-service
npm run start:dev

# Terminal 2
cd apps/order-processor
npm run start:dev
```

**Step 2: Tạo 1 order**

```bash
curl -X POST http://localhost:3001/orders \
  -H "Content-Type: application/json" \
  -d '{
    "userId": "user-123",
    "productId": "product-456",
    "amount": 99.99
  }'
```

**Step 3: Quan sát logs**

**Order Service (Producer):**
```
🆕 [abc-123] Creating order for user user-123
📤 [abc-123] Published OrderCreated with key=abc-123
📤 [abc-123] Published OrderPaid with key=abc-123
📤 [abc-123] Published OrderShipped with key=abc-123
```

**Order Processor (Consumer):**
```
🎯 [abc-123] OrderCreated | Partition=1 Offset=0
   Current state: CREATED
🎯 [abc-123] OrderPaid | Partition=1 Offset=1
   Current state: PAID
🎯 [abc-123] OrderShipped | Partition=1 Offset=2
   Current state: SHIPPED
```

**✅ Verify:**
- Tất cả events đều ở **CÙNG PARTITION** (ví dụ Partition 1)
- Events được nhận **THEO ĐÚNG THỨ TỰ**

---

### Practice 2: Multiple Orders in Parallel

**Step 1: Tạo nhiều orders cùng lúc**

```bash
for i in {1..5}; do
  curl -X POST http://localhost:3001/orders \
    -H "Content-Type: application/json" \
    -d "{
      \"userId\": \"user-$i\",
      \"productId\": \"product-$i\",
      \"amount\": 50
    }" &
done
wait
```

**Step 2: Quan sát logs**

**Expected:**
```
🎯 [order-1] OrderCreated | Partition=0 Offset=0
🎯 [order-2] OrderCreated | Partition=1 Offset=0
🎯 [order-3] OrderCreated | Partition=2 Offset=0
🎯 [order-1] OrderPaid | Partition=0 Offset=1
🎯 [order-4] OrderCreated | Partition=0 Offset=2
🎯 [order-2] OrderPaid | Partition=1 Offset=1
🎯 [order-5] OrderCreated | Partition=1 Offset=2
🎯 [order-3] OrderPaid | Partition=2 Offset=1
🎯 [order-1] OrderShipped | Partition=0 Offset=3
🎯 [order-4] OrderPaid | Partition=0 Offset=4
...
```

**✅ Verify:**
- Events của **cùng 1 order** luôn ở **cùng partition**
- Events của **khác order** có thể ở **khác partition**
- Trong mỗi partition, events **theo đúng thứ tự**

---

### Practice 3: Visualize Partition Distribution

**Tool:** Kafka UI

1. Mở: http://localhost:8080
2. Click vào topic: **order-events**
3. Click tab: **Messages**
4. Quan sát:
   - Partition ID
   - Message key
   - Message value

**Filter by Partition:**
- Partition 0 → chỉ hiện messages của orders được hash vào P0
- Partition 1 → chỉ hiện messages của orders được hash vào P1
- Partition 2 → chỉ hiện messages của orders được hash vào P2

---

### Practice 4: Test Ordering with Kafka CLI

**Consume from specific partition:**

```bash
docker exec -it kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic order-events \
  --partition 0 \
  --from-beginning \
  --property print.key=true \
  --property print.timestamp=true
```

**Expected:**
```
key=order-1	{"eventType":"OrderCreated",...}
key=order-1	{"eventType":"OrderPaid",...}
key=order-1	{"eventType":"OrderShipped",...}
key=order-4	{"eventType":"OrderCreated",...}
key=order-4	{"eventType":"OrderPaid",...}
...
```

**✅ Verify:** Messages với cùng key theo đúng thứ tự

---

## 7. Edge Cases Production - Các Vấn Đề Thực Tế

### 7.1. Key Skew (Hot Partition)

**Problem:**

```
1000 users tạo orders
→ 1 user (celebrity) tạo 500 orders
→ Tất cả events của celebrity vào cùng 1 partition
→ Partition đó bị overload
```

**Minh họa:**

```
Partition 0: [100 messages] ✅
Partition 1: [500 messages] ❌ Hot Partition!
Partition 2: [400 messages] ✅
```

**Solutions:**

**Option 1: Composite Key**

```typescript
// Thay vì:
key = userId  // ❌ Skewed

// Dùng:
key = `${userId}:${orderId}`  // ✅ Better distribution
```

**Option 2: Custom Partitioner**

```typescript
// Implement custom partitioning logic
function getPartition(userId: string): number {
  if (isCelebrity(userId)) {
    // Spread celebrity events across multiple partitions
    return randomPartition();
  }
  return hash(userId) % partitionCount;
}
```

**Option 3: Increase Partitions**

```bash
# Scale from 3 to 10 partitions
kafka-topics --alter \
  --topic order-events \
  --partitions 10
```

**Trade-off:** Mất ordering guarantee khi thay đổi số partitions!

---

### 7.2. Partition Rebalancing (Phase 4 sẽ học sâu)

**Problem:**

```
3 partitions, 3 consumers

Consumer 2 crash
→ Kafka rebalance
→ Partition 1 được assign cho Consumer 1 hoặc 3
→ Messages bị delay trong quá trình rebalance
```

**Best Practice:**
- Dùng **sticky partitioner** (Kafka 2.4+)
- Monitor consumer lag

---

### 7.3. Out-of-Order due to Retry

**Problem:**

```
Producer publish:
  OrderCreated (key=123) → P1
  OrderPaid (key=123) → P1
  
OrderPaid FAIL → Retry
  OrderPaid (retry) → P1 (có thể sau OrderShipped!)
```

**Solution:**
- Enable `enable.idempotence=true`
- Use `max.in.flight.requests.per.connection=1` (đảm bảo strict ordering)

**Config:**

```typescript
producer: {
  idempotent: true,
  maxInFlightRequests: 1,  // ← Strict ordering
}
```

**Trade-off:** Throughput giảm

---

### 7.4. Changing Number of Partitions

**Problem:**

```
Initial: 3 partitions
hash("order-123") % 3 = 1 → P1

Scale to 5 partitions:
hash("order-123") % 5 = 3 → P3  ❌ Different partition!
```

**Impact:**
- Ordering guarantee bị phá vỡ khi thay đổi số partitions
- Messages cũ ở P1, messages mới ở P3

**Best Practice:**
- **NEVER** change partition count after production start
- Plan partition count từ đầu (ví dụ: 10 partitions cho 1M users/day)

---

### 7.5. Null Key vs Empty String Key

```typescript
// Null key → Round-robin ❌
emit('topic', { key: null, value: data });

// Empty string key → Cùng partition ✅
emit('topic', { key: '', value: data });

// Proper key ✅
emit('topic', { key: orderId, value: data });
```

---

## 8. Refactor Lên Senior Level - Code Như Senior

### 8.1. Event Schema with Partition Key

#### `libs/shared/src/events/base.event.ts`

```typescript
export interface BaseEvent<T = any> {
  eventId: string;
  eventType: string;
  version: string;
  timestamp: string;
  source: string;
  data: T;
  metadata?: {
    correlationId?: string;
    causationId?: string;
    partitionKey?: string;  // ← Document partition key
  };
}
```

#### `libs/shared/src/events/order.events.ts`

```typescript
import { BaseEvent } from './base.event';

export interface OrderData {
  orderId: string;
  userId: string;
  productId?: string;
  amount?: number;
  status: string;
}

export type OrderCreatedEvent = BaseEvent<OrderData>;
export type OrderPaidEvent = BaseEvent<OrderData>;
export type OrderShippedEvent = BaseEvent<OrderData>;
```

---

### 8.2. Event Publisher với Partition Key Strategy

#### `libs/shared/src/kafka/partition-strategy.ts`

```typescript
export interface PartitionStrategy {
  getKey(event: any): string;
}

export class OrderPartitionStrategy implements PartitionStrategy {
  getKey(event: any): string {
    // ✅ Use orderId as partition key
    return event.data.orderId;
  }
}

export class UserPartitionStrategy implements PartitionStrategy {
  getKey(event: any): string {
    // ✅ Use userId as partition key
    return event.data.userId;
  }
}

export class CompositePartitionStrategy implements PartitionStrategy {
  getKey(event: any): string {
    // ✅ Use composite key for better distribution
    const { userId, orderId } = event.data;
    return `${userId}:${orderId}`;
  }
}
```

#### `apps/order-service/src/events/event-publisher.service.ts`

```typescript
import { Injectable, Inject, OnModuleInit } from '@nestjs/common';
import { ClientKafka } from '@nestjs/microservices';
import { PartitionStrategy } from '@app/shared/kafka/partition-strategy';

@Injectable()
export class EventPublisherService implements OnModuleInit {
  constructor(
    @Inject('KAFKA_SERVICE') private readonly kafkaClient: ClientKafka,
    private readonly partitionStrategy: PartitionStrategy,
  ) {}

  async onModuleInit() {
    await this.kafkaClient.connect();
  }

  async publish(topic: string, event: any): Promise<void> {
    const key = this.partitionStrategy.getKey(event);
    
    // Add partition key to metadata
    event.metadata = {
      ...event.metadata,
      partitionKey: key,
    };

    this.kafkaClient.emit(topic, {
      key,
      value: event,
    });

    console.log(`📤 Published ${event.eventType} to ${topic} with key=${key}`);
  }
}
```

---

### 8.3. Monitoring Partition Distribution

#### `apps/order-service/src/monitoring/partition-metrics.service.ts`

```typescript
import { Injectable } from '@nestjs/common';

interface PartitionMetrics {
  partition: number;
  messageCount: number;
  lastPublished: Date;
}

@Injectable()
export class PartitionMetricsService {
  private metrics = new Map<number, PartitionMetrics>();

  recordPublish(partition: number) {
    const current = this.metrics.get(partition) || {
      partition,
      messageCount: 0,
      lastPublished: new Date(),
    };

    current.messageCount++;
    current.lastPublished = new Date();
    
    this.metrics.set(partition, current);
  }

  getMetrics(): PartitionMetrics[] {
    return Array.from(this.metrics.values());
  }

  getSkewRatio(): number {
    const counts = Array.from(this.metrics.values()).map(m => m.messageCount);
    const max = Math.max(...counts);
    const min = Math.min(...counts);
    
    // Skew ratio: max/min
    // 1.0 = perfect distribution
    // >2.0 = skewed
    return max / min;
  }

  checkSkew(): boolean {
    const ratio = this.getSkewRatio();
    
    if (ratio > 2.0) {
      console.warn(`⚠️ Partition skew detected: ${ratio.toFixed(2)}`);
      return true;
    }
    
    return false;
  }
}
```

---

### 8.4. Health Check Endpoint

#### `apps/order-service/src/health/health.controller.ts`

```typescript
import { Controller, Get } from '@nestjs/common';
import { PartitionMetricsService } from '../monitoring/partition-metrics.service';

@Controller('health')
export class HealthController {
  constructor(
    private readonly partitionMetrics: PartitionMetricsService,
  ) {}

  @Get('partitions')
  getPartitionHealth() {
    const metrics = this.partitionMetrics.getMetrics();
    const skewRatio = this.partitionMetrics.getSkewRatio();
    
    return {
      partitions: metrics,
      skewRatio: skewRatio.toFixed(2),
      status: skewRatio < 2.0 ? 'healthy' : 'skewed',
    };
  }
}
```

**Response:**

```json
{
  "partitions": [
    { "partition": 0, "messageCount": 345, "lastPublished": "2024-01-15T10:30:00Z" },
    { "partition": 1, "messageCount": 320, "lastPublished": "2024-01-15T10:30:05Z" },
    { "partition": 2, "messageCount": 335, "lastPublished": "2024-01-15T10:30:03Z" }
  ],
  "skewRatio": "1.08",
  "status": "healthy"
}
```

---

### 8.5. Testing Ordering Guarantee

#### `apps/order-service/test/ordering.e2e.spec.ts`

```typescript
import { Test } from '@nestjs/testing';
import { INestApplication } from '@nestjs/common';
import { OrdersService } from '../src/orders/orders.service';

describe('Ordering Guarantee (e2e)', () => {
  let app: INestApplication;
  let orderService: OrdersService;
  const receivedEvents: any[] = [];

  beforeAll(async () => {
    const moduleRef = await Test.createTestingModule({
      imports: [AppModule],
    }).compile();

    app = moduleRef.createNestApplication();
    await app.init();
    
    orderService = app.get(OrdersService);
  });

  it('should maintain order for same orderId', async () => {
    // Publish 3 events for same order
    await orderService.createOrder('user-1', 'product-1', 100);

    // Wait for all events to be consumed
    await new Promise((resolve) => setTimeout(resolve, 2000));

    // Verify ordering
    const eventsForOrder = receivedEvents.filter(
      (e) => e.data.orderId === 'same-order-id',
    );

    expect(eventsForOrder[0].eventType).toBe('OrderCreated');
    expect(eventsForOrder[1].eventType).toBe('OrderPaid');
    expect(eventsForOrder[2].eventType).toBe('OrderShipped');
  });

  it('should distribute different orders across partitions', async () => {
    // Create 100 orders
    for (let i = 0; i < 100; i++) {
      await orderService.createOrder(`user-${i}`, `product-${i}`, 100);
    }

    await new Promise((resolve) => setTimeout(resolve, 5000));

    // Check partition distribution
    const partitions = new Set(receivedEvents.map((e) => e.partition));
    
    // Should use multiple partitions (not just 1)
    expect(partitions.size).toBeGreaterThan(1);
  });
});
```

---

## 9. Phỏng Vấn Thường Hỏi Gì - Interview Prep

### Q1: Tại sao Kafka không guarantee ordering toàn topic?

**Answer:**

Kafka **KHÔNG** guarantee ordering toàn topic vì lý do **performance và scalability**.

**Nếu guarantee ordering toàn topic:**

```
Topic → Single Queue (giống RabbitMQ)
    ↓
Only 1 consumer có thể đọc sequential
    ↓
Throughput: 1,000 msg/s
```

**With Partitions:**

```
Topic → 10 Partitions
    ↓
10 consumers đọc song song
    ↓
Throughput: 10,000 msg/s  (10x!)
```

**Trade-off:**
- ✅ Scalability: Throughput tăng tuyến tính với số partitions
- ❌ Ordering: Chỉ guarantee trong 1 partition

**Real-world:**
- Hầu hết use cases chỉ cần ordering **per entity** (per user, per order)
- Không cần ordering giữa các users khác nhau
- → Partition key giải quyết được 99% cases

---

### Q2: Làm thế nào để chọn partition key?

**Answer:**

**Rule of thumb:**
```
Partition Key = Entity ID mà bạn cần guarantee ordering
```

**Examples:**

| Use Case | Partition Key |
|----------|---------------|
| User events | `userId` |
| Order events | `orderId` |
| Payment events | `paymentId` hoặc `userId` |
| Sensor data | `sensorId` |
| Log aggregation | `serviceId` hoặc `hostId` |

**Bad Keys:**

❌ `timestamp` - Tất cả messages gần nhau về thời gian → cùng partition → hot partition

❌ `random()` - Mất ordering guarantee

❌ `null` - Round-robin, mất ordering

**Good Keys:**

✅ Entity ID với cardinality cao (nhiều values khác nhau)

✅ Composite key nếu cần: `userId:orderId`

---

### Q3: Điều gì xảy ra khi thay đổi số partitions?

**Answer:**

**Scenario:**

```
Before: 3 partitions
hash("order-123") % 3 = 1 → P1

After: Scale to 5 partitions
hash("order-123") % 5 = 3 → P3  ❌
```

**Problems:**

1. **Ordering bị phá vỡ:**
   ```
   P1: [OrderCreated, OrderPaid]  (old messages)
   P3: [OrderShipped]             (new messages)
   
   Consumer có thể nhận:
   OrderShipped → OrderCreated  ❌
   ```

2. **Không thể replay từ đầu:**
   ```
   Replay từ offset 0 → chỉ đọc P1, P2, P3
   Không đọc P4, P5 (partitions mới)
   ```

**Best Practices:**

✅ **Plan ahead:** Chọn số partitions đủ lớn từ đầu

Công thức:
```
partitions = max(
  expected_throughput_MB/s / single_partition_throughput_MB/s,
  number_of_consumers
)
```

Ví dụ:
```
Expected: 100 MB/s
Single partition: 10 MB/s
→ Min 10 partitions

But plan for growth: 20-30 partitions
```

❌ **NEVER** thay đổi partition count trong production nếu cần ordering

---

### Q4: Key skew là gì? Cách giải quyết?

**Answer:**

**Key Skew** = distribution không đều, 1 partition có quá nhiều messages.

**Example:**

```
Topic: user-events
Users: 1M normal users + 1 celebrity

Celebrity: 1M events/day → 1 partition
Normal users: 10K events/day → spread across partitions

Result:
  P0: [1M messages]     ← Hot partition!
  P1: [5K messages]
  P2: [5K messages]
  ...
```

**Problems:**
- Consumer lag trên hot partition
- Uneven load distribution
- Slow processing

**Solutions:**

**1. Composite Key:**

```typescript
// ❌ Skewed
key = userId

// ✅ Better
key = `${userId}:${timestamp % 10}`
// Celebrity events spread across 10 keys
```

**2. Custom Partitioner:**

```typescript
function getPartition(userId: string): number {
  if (isHotUser(userId)) {
    // Spread hot users across multiple partitions
    return randomInt(0, partitionCount);
  }
  
  return hash(userId) % partitionCount;
}
```

**Trade-off:** Mất ordering guarantee cho hot users

**3. Separate Topic:**

```
Normal users → user-events (10 partitions)
Hot users → celebrity-events (dedicated topic)
```

---

### Q5: Có nên dùng null key không?

**Answer:**

**NO**, trừ khi bạn **KHÔNG CẦN** ordering guarantee.

**Null Key:**

```typescript
emit('topic', { key: null, value: data });
```

**Result:** Round-robin distribution

```
msg1 → P0
msg2 → P1
msg3 → P2
msg4 → P0
...
```

**Use cases for null key:**
- Metrics collection (không cần ordering)
- Log aggregation (không cần ordering per service)
- Fire-and-forget events

**When to use proper key:**
- User events (need ordering per user)
- Order events (need ordering per order)
- Transaction events (need ordering per account)

**Rule:**
```
If (need ordering) {
  key = entityId
} else {
  key = null  // OK
}
```

---

### Q6: Làm thế nào để test ordering guarantee?

**Answer:**

**Test Strategy:**

**1. Unit Test - Partition Assignment:**

```typescript
describe('PartitionStrategy', () => {
  it('should assign same key to same partition', () => {
    const strategy = new OrderPartitionStrategy();
    
    const event1 = { data: { orderId: '123' } };
    const event2 = { data: { orderId: '123' } };
    
    const key1 = strategy.getKey(event1);
    const key2 = strategy.getKey(event2);
    
    expect(key1).toBe(key2);
  });
});
```

**2. Integration Test - Event Ordering:**

```typescript
it('should consume events in order', async () => {
  const orderId = 'test-order-123';
  
  // Publish 3 events
  await publisher.publish('OrderCreated', { orderId });
  await publisher.publish('OrderPaid', { orderId });
  await publisher.publish('OrderShipped', { orderId });
  
  // Wait for consumption
  await waitForEvents(3);
  
  // Verify order
  const events = getConsumedEvents(orderId);
  expect(events[0].eventType).toBe('OrderCreated');
  expect(events[1].eventType).toBe('OrderPaid');
  expect(events[2].eventType).toBe('OrderShipped');
});
```

**3. E2E Test - High Load:**

```typescript
it('should maintain ordering under load', async () => {
  const promises = [];
  
  // Create 100 orders in parallel
  for (let i = 0; i < 100; i++) {
    promises.push(createOrder(`order-${i}`));
  }
  
  await Promise.all(promises);
  await waitForAllEvents();
  
  // Verify each order's events are in order
  for (let i = 0; i < 100; i++) {
    const events = getEventsForOrder(`order-${i}`);
    expect(events).toBeInOrder();
  }
});
```

---

## 10. Bài Tập Mở Rộng - Advanced Exercises

### Exercise 1: Implement Partition Monitoring Dashboard

**Goal:** Build real-time dashboard hiển thị partition distribution.

**Requirements:**
1. Endpoint: `GET /metrics/partitions`
2. Response:
   ```json
   {
     "partitions": [
       { "id": 0, "messages": 1234, "lag": 0 },
       { "id": 1, "messages": 1567, "lag": 50 },
       { "id": 2, "messages": 1190, "lag": 10 }
     ],
     "skewRatio": 1.32,
     "status": "healthy"
   }
   ```
3. Alert nếu `skewRatio > 2.0`

---

### Exercise 2: Implement Custom Partitioner

**Goal:** Implement custom partitioner cho hot users.

**Requirements:**
1. Detect hot users (>1000 events/hour)
2. Spread hot user events across multiple partitions
3. Normal user events theo standard hash
4. Log: `"🔥 Hot user detected: {userId}"`

**Hint:**

```typescript
class SmartPartitioner {
  private hotUsers = new Set<string>();
  
  getPartition(key: string): number {
    if (this.hotUsers.has(key)) {
      // Random partition for hot users
      return Math.floor(Math.random() * partitionCount);
    }
    
    return hash(key) % partitionCount;
  }
}
```

---

### Exercise 3: Test Ordering Guarantee

**Goal:** Viết integration test verify ordering.

**Requirements:**
1. Publish 1000 events cho 1 order
2. Events: `OrderCreated`, `ItemAdded` (x998), `OrderCompleted`
3. Verify consumer nhận theo đúng thứ tự
4. Verify không có events bị lost

**Expected:**

```typescript
it('should handle 1000 events in order', async () => {
  const orderId = 'stress-test-order';
  
  await publish('OrderCreated', { orderId });
  
  for (let i = 0; i < 998; i++) {
    await publish('ItemAdded', { orderId, itemId: i });
  }
  
  await publish('OrderCompleted', { orderId });
  
  const events = await waitAndGetEvents(orderId);
  
  expect(events).toHaveLength(1000);
  expect(events[0].eventType).toBe('OrderCreated');
  expect(events[999].eventType).toBe('OrderCompleted');
});
```

---

### Exercise 4: Implement Composite Key Strategy

**Goal:** Implement composite key để tránh hot partition.

**Requirements:**
1. Key format: `userId:timestamp_hour`
2. Ví dụ: `user-123:2024-01-15-10`
3. Same user, same hour → same partition
4. Same user, different hour → có thể khác partition

**Trade-off:** Ordering chỉ guarantee trong cùng giờ

**Use case:** Analytics pipeline (không cần ordering strict)

---

### Exercise 5: Partition Rebalance Simulation

**Goal:** Simulate consumer crash và quan sát rebalance.

**Requirements:**
1. Chạy 3 consumers
2. Trong khi consume, kill 1 consumer
3. Log partition assignment trước và sau rebalance
4. Measure downtime (thời gian không consume)

**Expected:**

```
Before:
  C1 → P0
  C2 → P1
  C3 → P2

Kill C2

Rebalancing...

After:
  C1 → P0, P1
  C3 → P2

Downtime: 12.5s
```

---

## Summary

**Đã học:**
- ✅ Partition Key là gì và tại sao cần
- ✅ Ordering guarantee trong Kafka (partition-level)
- ✅ Implement producer với partition key
- ✅ Verify ordering với Kafka CLI và Kafka UI
- ✅ Edge cases: key skew, hot partition
- ✅ Best practices: chọn partition key, monitor skew

**Key Takeaways:**
- Kafka chỉ guarantee ordering **WITHIN a partition**
- Partition key quyết định message đi vào partition nào
- Cùng key → cùng partition → guaranteed order
- Key skew = hot partition → cần monitor và handle

**Production Checklist:**
- [ ] Chọn partition key phù hợp (entity ID)
- [ ] Monitor partition distribution
- [ ] Alert khi skew ratio > 2.0
- [ ] NEVER change partition count sau khi production
- [ ] Test ordering guarantee trong integration tests

**Next Phase:**
📌 **Phase 4: Consumer Group & Rebalance** - Hiểu cách Kafka scale consumers và handle failures

---

## Resources

**Official Docs:**
- [Kafka Partitioning](https://kafka.apache.org/documentation/#intro_topics)
- [Producer Configs](https://kafka.apache.org/documentation/#producerconfigs)

**Tools:**
- Kafka UI: http://localhost:8080
- Partition Monitoring: `kafka-consumer-groups`

**Further Reading:**
- [Choosing a Partition Key](https://www.confluent.io/blog/apache-kafka-producer-improvements-sticky-partitioner/)
- [Kafka Partitioning Strategy](https://medium.com/better-programming/kafka-partitioning-strategies-8c3f3f3b3e3e)
