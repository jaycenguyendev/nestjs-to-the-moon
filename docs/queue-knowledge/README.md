# Queue Knowledge - Learning Progress Tracker

> Lộ trình học về Queue System, Message Broker và Event-Driven Architecture  
> **Focus:** Kafka-first approach (80% Kafka, 20% RabbitMQ)

---

## 📚 Curriculum Overview

| Phase | Topic | Status | Time | File |
|-------|-------|--------|------|------|
| 0 | Queue Fundamentals | 🔲 Not Started | 1 week | - |
| 1 | RabbitMQ Introduction | 🟡 In Progress | 2-3 days | [01-rabbitmq-introduction.md](./01-rabbitmq-introduction.md) |
| 2 | Kafka Fundamentals | 🔲 Not Started | 1 week | - |
| 3 | Partitioning & Ordering | 🔲 Not Started | 1 week | - |
| 4 | Consumer Group & Rebalance | 🔲 Not Started | 1 week | - |
| 5 | Offset & Commit | 🔲 Not Started | 1 week | - |
| 6 | Delivery Semantics | 🔲 Not Started | 1 week | - |
| 7 | Retry & DLQ | 🔲 Not Started | 1 week | - |
| 8 | Idempotency | 🔲 Not Started | 1 week | - |
| 9 | Outbox Pattern | 🔲 Not Started | 1 week | - |
| 10 | Saga Pattern ⭐ | 🔲 Not Started | 2 weeks | - |
| 11 | CDC + Debezium | 🔲 Not Started | 1 week | - |
| 12 | Event Sourcing | 🔲 Not Started | 1 week | - |
| 13 | Analytics Pipeline | 🔲 Not Started | 1 week | - |

**Legend:**
- 🔲 Not Started
- 🟡 In Progress
- ✅ Completed

---

## 🎯 Current Phase: Phase 1 - RabbitMQ Introduction

**Goals:**
- ✅ Hiểu Producer/Consumer pattern
- ✅ Hiểu Async Processing
- 🟡 Test message persistence
- 🔲 Answer 3 key questions

**Tasks:**
- [x] Setup Docker với RabbitMQ
- [x] Implement Producer (API Service)
- [x] Implement Consumer (Email Worker)
- [ ] Practice 1: Test async processing
- [ ] Practice 2: Test message persistence
- [ ] Answer Question 1: Tại sao response time giảm?
- [ ] Answer Question 2: Message mất khi worker chết?
- [ ] Answer Question 3: 1000 requests có block API không?

---

## 📖 Documents

### Core Documents
- [**Roadmap & Introduction**](./00-roadmap-and-introduction.md) - Tổng quan lộ trình
- [**Phase 1: RabbitMQ Introduction**](./01-rabbitmq-introduction.md) - ⬅️ You are here

### Upcoming Documents
- Phase 2: ACK/NACK & Delivery Semantics
- Phase 3: Kafka Fundamentals
- Phase 10: Saga Pattern (Longest phase - 2 weeks)

---

## 🏗️ Project Architecture

### Current Phase (Phase 1)
```
apps/
├── api/                    # Producer
│   └── order.service.ts   # Publish order.created
├── email-worker/          # Consumer
│   └── email.consumer.ts  # Handle order.created
└── docker-compose.yml     # RabbitMQ

Infrastructure:
- RabbitMQ
```

### Final Architecture (End of Course)
```
apps/
├── api-gateway
├── order-service
├── payment-service
├── inventory-service
├── notification-service
├── analytics-service
└── audit-service

Infrastructure:
- Postgres
- Redis
- Kafka
- Debezium
- ClickHouse
- Grafana
```

---

## 🎓 Learning Objectives

By the end of this course, you will:

### Technical Skills
- ✅ Build Event-Driven Architecture
- ✅ Master Kafka (Producer, Consumer, Partition, Offset)
- ✅ Implement Saga Pattern for distributed transactions
- ✅ Handle idempotency and duplicate messages
- ✅ Use Outbox Pattern for consistency
- ✅ Build CDC pipeline with Debezium
- ✅ Implement Event Sourcing
- ✅ Create Analytics Pipeline

### Interview Preparation
- ✅ Answer Senior-level system design questions
- ✅ Explain trade-offs between RabbitMQ vs Kafka
- ✅ Discuss At-Least-Once vs Exactly-Once
- ✅ Design resilient distributed systems

---

## 💡 Key Concepts to Master

### Phase 1-2 (RabbitMQ)
- [ ] Producer/Consumer pattern
- [ ] Async Processing
- [ ] Message Persistence
- [ ] ACK/NACK mechanism
- [ ] Retry & DLQ
- [ ] Pub/Sub pattern

### Phase 2-13 (Kafka)
- [ ] Topic & Partition
- [ ] Ordering guarantee
- [ ] Consumer Group
- [ ] Rebalance
- [ ] Offset management
- [ ] At-Least-Once delivery
- [ ] Idempotency
- [ ] Outbox Pattern
- [ ] Saga Pattern (Choreography)
- [ ] CDC with Debezium
- [ ] Event Sourcing
- [ ] Replay mechanism

---

## 🔥 Critical Patterns

### 1. Idempotency Pattern
```typescript
// MUST implement for At-Least-Once delivery
if (exists(messageId)) return;
await process();
await insert(messageId);
```

### 2. Outbox Pattern
```typescript
// Atomic write: DB + Event
await transaction([
  insertOrder(),
  insertOutbox(event),
]);
```

### 3. Saga Pattern
```
OrderCreated
→ PaymentSucceeded
→ InventoryFailed
→ PaymentRefunded
→ OrderCancelled
```

---

## 📝 Practice Checklist

### Phase 1 (Current)
- [ ] Setup RabbitMQ with Docker
- [ ] Build Producer (Order API)
- [ ] Build Consumer (Email Worker)
- [ ] Test async processing
- [ ] Test message persistence when worker crashes
- [ ] Answer 3 key questions

### Next Phases
Will be added as you progress...

---

## 🚀 Quick Start

### 1. Start RabbitMQ
```bash
docker compose up -d
```

### 2. Run API Service
```bash
npm run start:dev api
```

### 3. Run Email Worker
```bash
npm run start:dev email-worker
```

### 4. Test
```bash
curl -X POST http://localhost:3000/orders
```

---

## 📌 Important Notes

### Why Kafka > RabbitMQ?

**RabbitMQ for:**
- Task Processing
- Background Jobs
- Simple pub/sub

**Kafka for:**
- Event Streaming
- Audit Logs
- Analytics
- CDC
- Event Sourcing
- **Used by: Netflix, Uber, LinkedIn, Grab, Shopee, TikTok**

### Mental Models

**setTimeout():**
- ❌ Not durable
- ❌ Lost on restart
- = Fake Async

**RabbitMQ/Kafka:**
- ✅ Durable
- ✅ Survives restart
- = Real Queue

---

## 🎯 Next Steps

1. Complete Phase 1 Practice exercises
2. Answer 3 key questions
3. Move to Phase 2: ACK/NACK & Delivery Semantics
4. Then dive deep into Kafka (Phase 2-13)

---

## 📚 Resources

- [RabbitMQ Official Docs](https://www.rabbitmq.com/documentation.html)
- [Kafka Official Docs](https://kafka.apache.org/documentation/)
- [NestJS Microservices](https://docs.nestjs.com/microservices/basics)

---

**Last Updated:** 2026-06-16  
**Current Phase:** Phase 1 - RabbitMQ Introduction  
**Status:** 🟡 In Progress
