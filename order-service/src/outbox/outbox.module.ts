import { Module } from '@nestjs/common';
import { DatabaseModule } from '../database/database.module.js';
import { RabbitMQModule } from '../rabbitmq/rabbitmq.module.js';
import { OutboxController } from './outbox.controller.js';
import { OutboxService } from './outbox.service.js';
import { OutboxWorker } from './outbox.worker.js';

@Module({
  imports: [DatabaseModule, RabbitMQModule],
  controllers: [OutboxController],
  providers: [OutboxService, OutboxWorker],
})
export class OutboxModule {}
