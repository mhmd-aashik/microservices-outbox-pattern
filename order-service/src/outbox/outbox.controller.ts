import { Controller, Get } from '@nestjs/common';
import type { OutboxEvent } from '../database/schema/index.js';
import { OutboxService } from './outbox.service.js';

@Controller('outbox')
export class OutboxController {
  constructor(private readonly outboxService: OutboxService) {}

  @Get()
  findAll(): Promise<OutboxEvent[]> {
    return this.outboxService.findAll();
  }
}
