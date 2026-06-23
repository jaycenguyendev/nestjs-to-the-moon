import { Body, Controller, Post } from '@nestjs/common';
import { OrdersService } from './orders.service';

export class CreateOrderDto {
  userId: string;
  productId: string;
  quantity: number;
  amount: number;
}

@Controller('orders')
export class OrdersController {
  constructor(private readonly orderService: OrdersService) {}

  @Post()
  createOrder(@Body() createOrderDto: CreateOrderDto) {
    const order = this.orderService.createOrder(createOrderDto);
    return {
      success: true,
      data: order,
    };
  }
}
