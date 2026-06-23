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
  handleOrderCreated(@Payload() event: OrderCreatedEvent) {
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
