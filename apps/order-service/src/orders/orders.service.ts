import { Inject, Injectable, OnModuleInit } from '@nestjs/common';
import { ClientKafka } from '@nestjs/microservices';
import { CreateOrderDto } from './orders.controller';
import { randomUUID } from 'crypto';

export interface Order {
  id: string;
  userId: string;
  productId: string;
  quantity: number;
  amount: number;
  status: string;
  createdAt: Date;
}

export interface OrderCreatedEvent {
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

  createOrder(createOrderDto: CreateOrderDto): Order {
    // 1. Save order to database (simulated)
    const order: Order = {
      id: randomUUID(),
      ...createOrderDto,
      status: 'CREATED',
      createdAt: new Date(),
    };
    console.log('💾 Order saved to DB:', order);

    // 2. Publish event to Kafka
    const event: OrderCreatedEvent = {
      eventId: randomUUID(),
      eventType: 'ORDER_CREATED',
      timestamp: new Date().toISOString(),
      data: order,
    };

    this.kafkaClient.emit('order-created', event);
    console.log('📤 Event published to Kafka:', event.eventType);
    return order;
  }
}
