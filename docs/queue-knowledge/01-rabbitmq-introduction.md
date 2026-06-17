# Phase 1: RabbitMQ Introduction

**Thời gian:** 2-3 ngày  
**Mục tiêu:** Hiểu Message Broker hoạt động thế nào

---

## Mục Tiêu Phase Này

**KHÔNG học RabbitMQ API sâu**

Chỉ hiểu:
```
Producer
    ↓
Broker
    ↓
Consumer
```

Và các khái niệm:
- ✅ Async Processing
- ✅ Decoupling
- ✅ Persistence

**Sau phase này bạn sẽ hiểu tại sao Kafka tồn tại.**

---

## Bài Toán Thực Tế

### Sync Processing (Vấn đề)

**Code hiện tại:**
```typescript
@Post()
async createOrder() {
  await this.orderRepo.save(...);
  await this.sendEmail(); // 5 giây!
  
  return {
    success: true,
  };
}
```

**Timeline:**
```
t=0ms    POST /orders
t=0~500ms    Create Order in DB
t=500~5500ms Send Email (SMTP slow)
t=5500ms     HTTP 200 Response
```

**Response time:** 5500ms 😱

---

### Async Processing (Giải pháp)

**Code mới:**
```typescript
@Post()
async createOrder() {
  await this.orderRepo.save(...);
  
  // Publish event, không chờ
  this.client.emit('order.created', order);
  
  return { success: true }; // Trả ngay
}
```

**Timeline:**
```
t=0ms        POST /orders
t=0~500ms    Create Order
t=500ms      Publish to RabbitMQ (1ms)
t=501ms      HTTP 200 Response ✅

Background Worker:
t=501~5501ms Send Email
```

**Response time:** 500ms 🚀

**Latency giảm:** 90%

---

## Mental Model Quan Trọng

### setTimeout() - Fake Async

**Code:**
```typescript
@Post()
async createOrder() {
  await this.createPayment(); // 500ms
  
  setTimeout(async () => {
    await this.sendEmail(); // 3s
    await this.generatePdf(); // 2s
  });
  
  return { success: true };
}
```

**Vấn đề nghiêm trọng:**

#### Case 1: Process chết
```
POST /orders
 ↓
Payment OK ✅
 ↓
HTTP 200 ✅
 ↓
(setTimeout chưa chạy)
 ↓
node process crash 💥
↓
Email ❌
PDF ❌
```

Job biến mất hoàn toàn.

#### Case 2: Deploy
```bash
pm2 restart
# hoặc
docker compose up --build
# hoặc
kubectl rollout restart deployment
```

**Kết quả:** Tất cả setTimeout() LOST

#### Case 3: Scale nhiều instance
```
API-1
API-2
API-3

Request:
Order1 → API1
Order2 → API2
Order3 → API3
```

Job nằm trong memory từng instance.

**Nếu API2 chết:**
- Order2 email mất
- Order2 pdf mất

---

### RabbitMQ - Real Queue

**Điều gì xảy ra khi server restart?**

```
Order Service
     ↓
Publish Message
     ↓
RabbitMQ (Persist to disk)
     ↓
HTTP 200
```

**Sau đó:**
- Order Service chết ❌
- Consumer chết ❌
- Pod restart 🔄
- Server reboot 🔄

**Message vẫn còn:**
```
RabbitMQ
 ↓
Queue (persisted)
 ↓
Consumer mới lên
 ↓
Send Email ✅
```

Không mất.

---

## So Sánh

| Feature | setTimeout | RabbitMQ |
|---------|-----------|----------|
| Async | ✅ | ✅ |
| Giảm latency | ✅ | ✅ |
| Durable | ❌ | ✅ |
| Retry | ❌ | ✅ |
| Scale | ❌ | ✅ |
| Recovery | ❌ | ✅ |
| Monitoring | ❌ | ✅ |

**Kết luận:**
- `setTimeout()` = **Fake Async**
- RabbitMQ = **Real Queue**

---

## Project Structure

```
apps/
├── api/
│   ├── order.controller.ts
│   ├── order.service.ts
│   └── order.module.ts
└── email-worker/
    ├── email.consumer.ts
    └── email.module.ts

docker-compose.yml
```

---

## Setup

### 1. Docker Compose

**docker-compose.yml:**
```yaml
services:
  rabbitmq:
    image: rabbitmq:3-management
    ports:
      - "5672:5672"   # AMQP
      - "15672:15672" # Management UI
    environment:
      RABBITMQ_DEFAULT_USER: guest
      RABBITMQ_DEFAULT_PASS: guest
```

**Run:**
```bash
docker compose up -d
```

**Management UI:**
```
http://localhost:15672
Username: guest
Password: guest
```

---

### 2. Install Dependencies

```bash
npm i @nestjs/microservices amqplib amqp-connection-manager
```

---

## Implementation

### API Service (Producer)

**order.module.ts:**
```typescript
import { Module } from '@nestjs/common';
import { ClientsModule, Transport } from '@nestjs/microservices';

@Module({
  imports: [
    ClientsModule.register([
      {
        name: 'ORDER_QUEUE',
        transport: Transport.RMQ,
        options: {
          urls: ['amqp://localhost:5672'],
          queue: 'order_queue',
          queueOptions: {
            durable: true, // Persist to disk
          },
        },
      },
    ]),
  ],
})
export class OrderModule {}
```

**order.service.ts:**
```typescript
import { Injectable, Inject } from '@nestjs/common';
import { ClientProxy } from '@nestjs/microservices';

@Injectable()
export class OrderService {
  constructor(
    @Inject('ORDER_QUEUE')
    private readonly client: ClientProxy,
  ) {}

  async createOrder() {
    const order = {
      orderId: Date.now(),
      userId: 1,
    };

    console.log('💾 Save order to DB');

    // Publish event - KHÔNG chờ
    this.client.emit('order.created', order);

    console.log('📤 Published order.created event');

    return order;
  }
}
```

**order.controller.ts:**
```typescript
import { Controller, Post } from '@nestjs/common';

@Controller('orders')
export class OrderController {
  constructor(private readonly orderService: OrderService) {}

  @Post()
  createOrder() {
    return this.orderService.createOrder();
  }
}
```

---

### Email Worker (Consumer)

**email.consumer.ts:**
```typescript
import { Controller } from '@nestjs/common';
import { EventPattern, Payload } from '@nestjs/microservices';

@Controller()
export class EmailConsumer {
  @EventPattern('order.created')
  async handle(@Payload() data: any) {
    console.log('📧 Start sending email', data);

    // Simulate slow email sending
    await this.sleep(10000);

    console.log('✅ Email sent', data.orderId);
  }

  private sleep(ms: number) {
    return new Promise((resolve) => setTimeout(resolve, ms));
  }
}
```

**email.module.ts:**
```typescript
import { Module } from '@nestjs/common';
import { Transport, MicroserviceOptions } from '@nestjs/microservices';

@Module({
  imports: [],
  controllers: [EmailConsumer],
})
export class EmailModule {}
```

**main.ts (Email Worker):**
```typescript
import { NestFactory } from '@nestjs/core';
import { Transport, MicroserviceOptions } from '@nestjs/microservices';
import { EmailModule } from './email.module';

async function bootstrap() {
  const app = await NestFactory.createMicroservice<MicroserviceOptions>(
    EmailModule,
    {
      transport: Transport.RMQ,
      options: {
        urls: ['amqp://localhost:5672'],
        queue: 'order_queue',
        queueOptions: {
          durable: true,
        },
      },
    },
  );

  await app.listen();
  console.log('🚀 Email Worker is running');
}

bootstrap();
```

---

## Practice 1: Async Processing

### Step 1: Chạy services

**Terminal 1 - API:**
```bash
npm run start:dev api
```

**Terminal 2 - Email Worker:**
```bash
npm run start:dev email-worker
```

### Step 2: Gọi API

```bash
curl -X POST http://localhost:3000/orders
```

### Step 3: Quan sát

**API Log:**
```
💾 Save order to DB
📤 Published order.created event
```

**Response (ngay lập tức):**
```json
{
  "orderId": 1234567890,
  "userId": 1
}
```

**Response time:** ~100-200ms

**Email Worker Log (sau 10s):**
```
📧 Start sending email { orderId: 1234567890, userId: 1 }
✅ Email sent 1234567890
```

### Câu hỏi

**Q1: Tại sao API trả về nhanh?**

Vì:
```
POST /orders
      ↓
save order
      ↓
publish message (1ms)
      ↓
return ← KHÔNG chờ email
```

API không chờ email được gửi.

**Q2: Đây có phải là Async Processing?**

✅ Có. Đây là **Real Async** với durable queue.

---

## Practice 2: Persistence Test (CỰC KỲ QUAN TRỌNG)

### Scenario

Kiểm tra xem message có mất khi worker chết không.

### Step 1: Gọi API

```bash
curl -X POST http://localhost:3000/orders
```

### Step 2: Ngay lập tức kill worker

Trong lúc worker đang `sleep(10000)`:

**Terminal 2:**
```bash
Ctrl + C
```

Hoặc:
```bash
docker stop email-worker
```

### Step 3: Quan sát

**RabbitMQ Management UI:**
```
Queues → order_queue

Ready: 1
Unacked: 0
```

Message **KHÔNG mất**!

### Step 4: Restart worker

```bash
npm run start:dev email-worker
```

### Step 5: Quan sát

Worker tự động nhận lại message và xử lý:
```
📧 Start sending email { orderId: 1234567890, userId: 1 }
✅ Email sent 1234567890
```

---

## Sequence Diagrams

### Sync Processing (Old)

```
┌──────┐         ┌─────┐         ┌───────┐
│Client│         │ API │         │ Email │
└──┬───┘         └──┬──┘         └───┬───┘
   │                │                │
   │ POST /orders   │                │
   ├───────────────>│                │
   │                │                │
   │                │  sendEmail()   │
   │                ├───────────────>│
   │                │                │
   │                │ (wait 5s...)   │
   │                │                │
   │                │<───────────────┤
   │                │   OK           │
   │<───────────────┤                │
   │  200 (5500ms)  │                │
   │                │                │
```

**Latency:** 5500ms

### Queue Processing (New)

```
┌──────┐    ┌─────┐    ┌──────────┐    ┌──────┐
│Client│    │ API │    │ RabbitMQ │    │Worker│
└──┬───┘    └──┬──┘    └────┬─────┘    └──┬───┘
   │           │            │              │
   │POST       │            │              │
   ├──────────>│            │              │
   │           │            │              │
   │           │ publish    │              │
   │           ├───────────>│              │
   │           │            │              │
   │<──────────┤            │              │
   │200 (500ms)│            │              │
   │           │            │              │
   │           │            │   consume    │
   │           │            │<─────────────┤
   │           │            │              │
   │           │            │              │
   │           │            │  sendEmail() │
   │           │            │  (5s)        │
   │           │            │              │
```

**Latency:** 500ms

---

## Nhiệm Vụ (Phải Làm Trước Khi Sang Phase Tiếp)

Hãy tự build:
```
api
    ↓
RabbitMQ
    ↓
email-worker
```

Và trả lời **3 câu hỏi** này:

### Câu 1
**Tại sao response time giảm từ 10s xuống 200ms?**

<details>
<summary>Xem đáp án</summary>

Vì API không chờ email được gửi. 

Flow cũ:
```
save order → send email (10s) → return
```

Flow mới:
```
save order → publish event (1ms) → return
↓
Worker xử lý background (10s)
```

</details>

---

### Câu 2
**Nếu worker chết giữa lúc xử lý, message còn hay mất?**

<details>
<summary>Xem đáp án</summary>

**Còn** (nếu dùng `durable: true`).

RabbitMQ persist message vào disk. Khi worker chết, message vẫn trong queue và sẽ được gửi lại cho worker mới.

Đây là điểm khác biệt với `setTimeout()`.

</details>

---

### Câu 3
**Nếu gọi `curl -X POST /orders` 1000 lần, API có bị block bởi email không?**

<details>
<summary>Xem đáp án</summary>

**Không**.

API chỉ:
1. Save order (500ms)
2. Publish event (1ms)
3. Return

Email được xử lý bởi worker riêng. 1000 requests sẽ tạo 1000 messages trong queue, worker sẽ consume từng cái một.

API throughput không bị ảnh hưởng bởi email processing time.

</details>

---

## Production Discussion

### Phỏng vấn thường hỏi

**Q: Tại sao không dùng `setTimeout()` trong production?**

**A:**
```
setTimeout chỉ tạo async execution trong phạm vi process.
Không có durability, retry, acknowledgement, delivery guarantee.
Khi process crash, job mất.
Khi deploy, job mất.
Khi scale, job không được distribute.

Đó là lý do Message Broker như RabbitMQ/Kafka tồn tại.
```

---

**Q: Message có thể mất không?**

**A:**

Có thể mất nếu:
- `durable: false` - queue không persist
- `autoAck: true` - auto acknowledge trước khi xử lý
- RabbitMQ chưa kịp flush to disk

Để guarantee không mất:
- `durable: true` - persist queue
- `persistent: true` - persist message
- Manual ACK - acknowledge sau khi xử lý thành công

---

**Q: Có thể có duplicate message không?**

**A:**

Có thể. RabbitMQ guarantee **At-Least-Once Delivery**.

Duplicate xảy ra khi:
- Consumer xử lý xong nhưng crash trước khi ACK
- Network issue khi send ACK
- Timeout

→ Phải implement **Idempotency** (Phase 8)

---

## Key Takeaways

✅ **Producer/Consumer pattern** tách xử lý async  
✅ **Message Broker** đảm bảo durability  
✅ **setTimeout()** không phải real queue  
✅ **RabbitMQ** persist messages, survive restarts  
✅ **Response time** ≠ **Processing time**

---

## Next Phase

Khi bạn đã:
- ✅ Build được API + Worker
- ✅ Trả lời được 3 câu hỏi
- ✅ Test được persistence

→ Chuyển sang **Phase 2: ACK/NACK & Delivery Semantics**

File: `02-ack-nack-delivery.md`

---

**Status:** 🟡 In Progress  
**Next:** ACK/NACK mechanism
