import { Module } from '@nestjs/common';
import { DatabaseModule } from '../database/database.module.js';
import { RabbitMQModule } from '../rabbitmq/rabbitmq.module.js';
import { NotificationsConsumer } from './notifications.consumer.js';

@Module({
  imports: [DatabaseModule, RabbitMQModule],
  providers: [NotificationsConsumer],
})
export class NotificationsModule {}
