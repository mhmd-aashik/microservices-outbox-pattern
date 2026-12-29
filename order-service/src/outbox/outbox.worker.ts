import { Injectable, Logger } from '@nestjs/common';
import { Interval } from '@nestjs/schedule';
import type { OutboxEvent } from '../database/schema/index.js';
import { RabbitMQService } from '../rabbitmq/rabbitmq.service.js';
import { OutboxService } from './outbox.service.js';

const POLL_INTERVAL_MS = 5_000;

@Injectable()
export class OutboxWorker {
  private readonly logger = new Logger(OutboxWorker.name);
  private isRunning = false;

  constructor(
    private readonly outboxService: OutboxService,
    private readonly rabbitmqService: RabbitMQService,
  ) {}

  @Interval('outbox-worker', POLL_INTERVAL_MS)
  async poll(): Promise<void> {
    if (this.isRunning) {
      this.logger.warn('Outbox worker skipped; previous run is still in progress', {
        event: 'outbox.worker.skipped',
      });
      return;
    }

    this.isRunning = true;

    try {
      const pendingEvents = await this.outboxService.findPending();

      for (const event of pendingEvents) {
        await this.publishEvent(event);
      }
    } catch (error) {
      this.logger.error('Outbox worker poll failed', {
        event: 'outbox.worker.poll_failed',
        error: getErrorMessage(error),
      });
    } finally {
      this.isRunning = false;
    }
  }

  private async publishEvent(event: OutboxEvent): Promise<void> {
    try {
      await this.rabbitmqService.publish({
        eventId: event.id,
        routingKey: event.eventType,
        payload: event.payload,
      });
    } catch (error) {
      const errorMessage = getErrorMessage(error);

      try {
        await this.outboxService.markFailed(event.id, errorMessage);
      } catch (updateError) {
        this.logger.error('Failed to record outbox publish failure', {
          event: 'outbox.event.mark_failed_error',
          outboxEventId: event.id,
          error: getErrorMessage(updateError),
        });
      }

      this.logger.warn('Outbox event publish failed', {
        event: 'outbox.event.publish_failed',
        outboxEventId: event.id,
        eventType: event.eventType,
        retryCount: event.retryCount + 1,
        error: errorMessage,
      });
      return;
    }

    try {
      await this.outboxService.markPublished(event.id);
    } catch (error) {
      this.logger.error('Outbox event published but could not be marked as published', {
        event: 'outbox.event.mark_published_failed',
        outboxEventId: event.id,
        eventType: event.eventType,
        error: getErrorMessage(error),
      });
      return;
    }

    this.logger.log('Outbox event published', {
      event: 'outbox.event.published',
      outboxEventId: event.id,
      eventType: event.eventType,
      retryCount: event.retryCount,
    });
  }
}

function getErrorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}
