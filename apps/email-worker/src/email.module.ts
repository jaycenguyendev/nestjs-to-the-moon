import { Module } from '@nestjs/common';
import { EmailConsumer } from './email.consumer';

@Module({
  imports: [],
  controllers: [EmailConsumer],
})
export class EmailModule {}
