import { Inject, Injectable } from '@nestjs/common';
import { ClientProxy } from '@nestjs/microservices';

@Injectable()
export class OrderService {
  constructor(@Inject('ORDER_QUEUE') private readonly client: ClientProxy) {}
  async createOrder() {
    const order = {
      orderId: Date.now(),
      userId: 1,
    };

    console.log('💾 Save order to DB');
    //publish event
    this.client.emit('order.created', order);

    console.log('📤 Published order.created event');
    return order;
  }
}
