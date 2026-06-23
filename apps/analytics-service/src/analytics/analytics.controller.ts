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
  handleOrderCreated(@Payload() event: OrderCreatedEvent) {
    console.log('📊 [Analytics] Received event:', event.eventId);

    // Update analytics
    this.orderCount++;
    this.totalRevenue += event.data.amount;

    console.log(`📊 Total Orders: ${this.orderCount}`);
    console.log(`💰 Total Revenue: $${this.totalRevenue}`);
  }
}
