# Queue System Learning Roadmap - Kafka-First Approach

## Overview

Đây là lộ trình học về Queue System, Message Broker và Event-Driven Architecture với trọng tâm là **Kafka**, dành cho Senior Backend Engineer.

**Tỷ lệ học tập:**
- RabbitMQ: 20% (chỉ để hiểu fundamentals)
- Kafka: 80% (trọng tâm chính)

**Mục tiêu cuối khóa:**
- Hiểu sâu về Event-Driven Architecture
- Master Kafka và các pattern liên quan
- Build được hệ thống microservices với Saga Pattern
- Implement CDC, Event Sourcing, Analytics Pipeline

---

## Roadmap Tổng Thể

### Phase 0: Queue Fundamentals
**Thời gian:** 1 tuần  
**Mục tiêu:** Hiểu các khái niệm cơ bản

- Sync vs Async
- Producer vs Consumer
- Delivery Semantics
- Idempotency

**Câu hỏi phải trả lời được:**
- At Least Once là gì?
- Duplicate xảy ra khi nào?
- Exactly Once có thật không?

---

### Phase 1: RabbitMQ Introduction
**Thời gian:** 2-3 ngày  
**Mục tiêu:** Hiểu Message Broker hoạt động thế nào

**Chỉ cần học:**
- ✅ Producer
- ✅ Consumer
- ✅ ACK
- ✅ Retry
- ✅ DLQ

**KHÔNG học sâu:**
- ❌ Exchange types
- ❌ Quorum Queue
- ❌ Lazy Queue
- ❌ Publisher Confirm
- ❌ Cluster Mirroring
- ❌ Federation
- ❌ Shovel

**Project:**
```
POST /orders
     ↓
RabbitMQ
     ↓
Email Worker
```

---

### Phase 2: Kafka Fundamentals
**Thời gian:** 1 tuần  
**Mục tiêu:** Hiểu kiến trúc cơ bản của Kafka

**Khái niệm:**
- Producer
- Topic
- Partition
- Consumer Group

**Project:**
```
Order Service
      ↓
order-created topic
      ↓
Analytics + Audit + Notification
```

**Practice:**
- Tạo 3 partitions
- Publish nhiều messages
- Quan sát cách message được phân phối

---

### Phase 3: Partitioning & Ordering
**Thời gian:** 1 tuần  
**Mục tiêu:** Hiểu ordering guarantee trong Kafka

**Khái niệm quan trọng:**
```
key = userId
      ↓
same partition
      ↓
ordering guarantee
```

**Practice:**
```javascript
// Publish với key
User1: create → update → delete
Key: key = userId

// Quan sát: 3 events luôn cùng partition
```

**Câu hỏi phỏng vấn:**
> Tại sao Kafka không guarantee ordering toàn topic?

---

### Phase 4: Consumer Group & Rebalance
**Thời gian:** 1 tuần  
**Mục tiêu:** Hiểu cách Kafka scale consumers

**Khái niệm:**
```
Topic
   ↓
Partition0 + Partition1 + Partition2

Consumer Group:
   C1 + C2 + C3
```

**Practice:**
- Scale: `docker compose up --scale consumer=3`
- Kill: `docker kill consumer-2`
- Quan sát: rebalance

**Câu hỏi phỏng vấn:**
> Điều gì xảy ra khi consumer join/leave?

---

### Phase 5: Offset & Commit
**Thời gian:** 1 tuần  
**Mục tiêu:** Hiểu cơ chế offset và commit

**Auto Commit (Nguy hiểm):**
```
consume → commit → crash
↓
Message LOST
```

**Manual Commit (An toàn):**
```
consume → process → commit
```

**Practice:**
```javascript
// Random throw error
if (Math.random() > 0.5) {
  throw new Error();
}
// Quan sát: offset có commit hay không
```

---

### Phase 6: Delivery Semantics
**Thời gian:** 1 tuần  
**Mục tiêu:** Hiểu 3 loại delivery guarantee

**3 loại:**
1. **At Most Once** - có thể mất message
2. **At Least Once** - có thể duplicate
3. **Exactly Once Semantics (EOS)** - guarantee duy nhất

**Project:**
```
Payment: PaymentSuccess
Consume: 2 lần
↓
Implement: Idempotency
```

---

### Phase 7: Retry & DLQ in Kafka
**Thời gian:** 1 tuần  
**Mục tiêu:** Xử lý failed messages

**Flow:**
```
main topic
    ↓
retry1 topic
    ↓
retry2 topic
    ↓
dlq topic
```

**Implementation:**
```
payment.success
payment.retry
payment.dlq
```

---

### Phase 8: Idempotency
**Thời gian:** 1 tuần  
**Mục tiêu:** Xử lý duplicate messages

**Problem:**
```javascript
PaymentSuccess consume 2 lần
wallet.balance -= 100
↓
Kết quả: -200$ (BUG!)
```

**Solution:**
```sql
CREATE TABLE processed_messages (
  id UUID PRIMARY KEY,
  message_id VARCHAR UNIQUE
);
```

```javascript
if (exists(messageId)) return;
await process();
await insert(messageId);
```

**Nguyên tắc:**
> RabbitMQ/Kafka guarantee: **At Least Once**  
> → Duplicate là bình thường  
> → Phải tự implement idempotency

---

### Phase 9: Outbox Pattern
**Thời gian:** 1 tuần  
**Mục tiêu:** Đảm bảo consistency giữa DB và Kafka

**❌ Sai:**
```javascript
await repo.save(order);
await publish(); // Nếu Kafka down → Lost Event
```

**✅ Đúng:**
```
Transaction:
  ├── orders table
  └── outbox table
↓
commit cùng lúc

Publisher:
  poll outbox
  → publish kafka
  → mark processed
```

**Tables:**
```sql
orders
outbox (id, aggregate_id, event_type, payload, processed)
```

**Nguyên tắc:**
> Outbox = DB consistency, KHÔNG phải Message consistency

---

### Phase 10: Saga Pattern ⭐⭐⭐⭐⭐
**Thời gian:** 2 tuần (Phase dài nhất)  
**Mục tiêu:** Distributed transaction alternative

**Problem:**
```
Order → Payment → Inventory → Shipping
                      ↓
              Inventory: Out of Stock
                      ↓
           Tiền đã trừ - làm sao rollback?
```

**Solution: Choreography Saga**
```
OrderCreated
      ↓
PaymentSucceeded
      ↓
InventoryFailed
      ↓
PaymentRefunded
      ↓
OrderCancelled
```

**Services cần build:**
- order-service (OrderCreated, OrderCancelled)
- payment-service (PaymentSucceeded, PaymentRefunded)
- inventory-service (InventoryReserved, InventoryFailed)

**Flow thành công:**
```
OrderCreated
→ PaymentSucceeded
→ InventoryReserved
→ OrderCompleted
```

**Flow thất bại (Compensation):**
```
OrderCreated
→ PaymentSucceeded
→ InventoryFailed
→ PaymentRefunded
→ OrderCancelled
```

**Senior-level Problems:**
1. **Duplicate Event:** PaymentRefunded x2 → refund 2 lần → Cần Idempotency
2. **Event Lost:** DB commit OK, Kafka fail → Cần Outbox Pattern
3. **Consumer Crash:** Refund OK, commit fail → Cần Idempotent Consumer
4. **Event Ordering:** PaymentRefunded arrive trước PaymentSucceeded → Cần Partition Key

**Nguyên tắc:**
> Saga = Eventually Consistent, KHÔNG phải Distributed Transaction

---

### Phase 11: CDC + Debezium
**Thời gian:** 1 tuần  
**Mục tiêu:** Tự động capture DB changes

**Architecture:**
```
Postgres
    ↓
Debezium
    ↓
Kafka
```

**Practice:**
```sql
INSERT INTO orders...
↓
Kafka: OrderCreated tự sinh
```

---

### Phase 12: Event Sourcing
**Thời gian:** 1 tuần  
**Mục tiêu:** Store events thay vì state

**Events:**
```
OrderCreated
OrderPaid
OrderCancelled
```

**Replay:**
```
Delete: read database
Replay: offset=0
→ Rebuild toàn bộ state
```

---

### Phase 13: Analytics Pipeline
**Thời gian:** 1 tuần  
**Mục tiêu:** Build end-to-end data pipeline

**Architecture:**
```
Postgres
    ↓
Debezium
    ↓
Kafka
    ↓
ClickHouse
    ↓
Grafana
```

**Đây là kiến trúc thực tế của:**
- Netflix
- Uber
- LinkedIn
- Grab
- Shopee
- TikTok

---

## Project Cuối Khóa

**Services:**
```
apps/
├── api-gateway
├── order-service
├── payment-service
├── inventory-service
├── notification-service
├── analytics-service
└── audit-service
```

**Infrastructure:**
```
- Postgres
- Redis
- Kafka
- Debezium
- ClickHouse
- Grafana
```

**Skills đạt được:**
- ✅ Producer & Consumer
- ✅ Topic & Partition
- ✅ Ordering Guarantee
- ✅ Consumer Group & Rebalance
- ✅ Offset & Commit
- ✅ Retry & DLQ
- ✅ Idempotency
- ✅ Outbox Pattern
- ✅ Saga Pattern
- ✅ CDC
- ✅ Event Sourcing
- ✅ Replay
- ✅ Analytics Pipeline

---

## Tại Sao Kafka > RabbitMQ?

### RabbitMQ giải quyết:
- Task Processing
- Background Jobs
- Email
- Notification
- RPC

### Kafka giải quyết:
- Event Streaming
- Audit Log
- Analytics
- CDC
- Event Sourcing
- Real-time Processing
- Data Pipeline
- Recommendation Engine
- Fraud Detection

### Các công ty lớn dùng Kafka:
- Netflix
- Uber
- LinkedIn
- Grab
- Shopee
- TikTok
- Stripe
- Airbnb

---

## Mental Models Quan Trọng

### RabbitMQ:
```
Task Queue
↓
Xử lý và xóa message
```

### Kafka:
```
Distributed Event Log
↓
Lưu message mãi mãi (theo retention)
↓
Có thể replay
```

### setTimeout vs Queue:

**setTimeout:**
- ✅ Giảm latency
- ❌ Không durable
- ❌ Không retry
- ❌ Không scale
- ❌ Không recover
- ❌ Không monitoring
- **= Fake Async**

**RabbitMQ/Kafka:**
- ✅ Durable
- ✅ Retry
- ✅ Scale
- ✅ Recovery
- ✅ Monitoring
- **= Real Queue**

---

## Format Học Tập Cho Mỗi Phase

Mỗi phase sẽ đi theo format:

1. **Concept** - Khái niệm lý thuyết
2. **Vấn đề thực tế** - Bài toán cần giải quyết
3. **Sequence Diagram** - Vẽ flow
4. **Code NestJS** - Implementation
5. **Docker** - Infrastructure setup
6. **Practice** - Bài tập thực hành
7. **Edge cases production** - Các vấn đề thực tế
8. **Refactor lên Senior level** - Code như Senior
9. **Phỏng vấn thường hỏi gì** - Interview prep
10. **Bài tập mở rộng** - Advanced exercises

---

## Next Steps

Bắt đầu với **Phase 1: RabbitMQ Introduction** (2-3 ngày)

File: `01-rabbitmq-introduction.md`
