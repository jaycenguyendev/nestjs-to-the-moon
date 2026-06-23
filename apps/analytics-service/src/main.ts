import { NestFactory } from '@nestjs/core';
import { AppModule } from './app.module';
import { Transport, MicroserviceOptions } from '@nestjs/microservices';

async function bootstrap() {
  const app = await NestFactory.createMicroservice<MicroserviceOptions>(
    AppModule,
    {
      transport: Transport.KAFKA,
      options: {
        client: {
          clientId: 'analytics-service',
          brokers: ['localhost:9092'],
        },
        consumer: {
          groupId: 'analytics-consumer-group',
        },
      },
    },
  );

  await app.listen();
  console.log('📊 Analytics Service is listening...');
}
bootstrap();
