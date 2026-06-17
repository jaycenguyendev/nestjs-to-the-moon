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
