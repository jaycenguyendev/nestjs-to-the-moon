import { NestFactory } from '@nestjs/core';
import { MicroserviceOptions, Transport } from '@nestjs/microservices';
import { EmailModule } from './email.module';

async function bootstrap() {
  const app = await NestFactory.createMicroservice<MicroserviceOptions>(
    EmailModule,
    {
      transport: Transport.RMQ,
      options: {
        urls: ['amqp://localhost:5672'],
        queue: 'order_queue',
        noAck: false, // Manual ACK - QUAN TRỌNG!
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
