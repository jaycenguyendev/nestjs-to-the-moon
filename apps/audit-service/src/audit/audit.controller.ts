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
  handleOrderCreated(@Payload() event: OrderCreatedEvent) {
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
