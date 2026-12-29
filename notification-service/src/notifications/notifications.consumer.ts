import { Inject, Injectable, Logger, type OnModuleInit } from '@nestjs/common';
import type { ConsumeMessage } from 'amqplib';
import { eq } from 'drizzle-orm';
import { DATABASE, type Database } from '../database/database.module.js';
import { processedEvents } from '../database/schema/processed-events.schema.js';
import { RabbitMQService, type MessageOutcome } from '../rabbitmq/rabbitmq.service.js';

const ORDER_CREATED_EVENT_TYPE = 'order.created';
const UUID_PATTERN = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

interface OrderCreatedPayload {
  orderId: string;
  productName: string;
  quantity: number;
}

interface ValidatedMessage {
  eventId: string;
  eventType: string;
  payload: OrderCreatedPayload;
}

function isOrderCreatedPayload(value: unknown): value is OrderCreatedPayload {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    return false;
  }

  const payload = value as Record<string, unknown>;

  return (
    typeof payload.orderId === 'string' &&
    UUID_PATTERN.test(payload.orderId) &&
    typeof payload.productName === 'string' &&
    payload.productName.trim().length > 0 &&
    payload.productName.length <= 255 &&
    typeof payload.quantity === 'number' &&
    Number.isInteger(payload.quantity) &&
    payload.quantity > 0
  );
}

@Injectable()
export class NotificationsConsumer implements OnModuleInit {
  private readonly logger = new Logger(NotificationsConsumer.name);

  constructor(
    @Inject(DATABASE) private readonly db: Database,
    private readonly rabbitmqService: RabbitMQService,
  ) {}

  onModuleInit(): void {
    this.rabbitmqService.startConsuming((message) => this.handleMessage(message));
  }

  private async handleMessage(message: ConsumeMessage): Promise<MessageOutcome> {
    const validated = this.validateMessage(message);

    if (validated === null) {
      return 'reject';
    }

    const { eventId, eventType } = validated;

    try {
      const existing = await this.db
        .select({ id: processedEvents.id })
        .from(processedEvents)
        .where(eq(processedEvents.eventId, eventId))
        .limit(1);

      if (existing.length > 0) {
        this.logger.log('Duplicate event acknowledged without processing', {
          event: 'notification.duplicate_skipped',
          eventId,
          eventType,
        });
        return 'ack';
      }

      const processed = await this.db.transaction(async (tx) => {
        const [inserted] = await tx
          .insert(processedEvents)
          .values({ eventId, eventType })
          .onConflictDoNothing({ target: processedEvents.eventId })
          .returning({ id: processedEvents.id });

        if (inserted === undefined) {
          return false;
        }

        this.logOrderNotification(validated);
        return true;
      });

      if (!processed) {
        this.logger.log('Concurrent duplicate event acknowledged without processing', {
          event: 'notification.duplicate_skipped',
          eventId,
          eventType,
        });
      }

      return 'ack';
    } catch (error) {
      this.logger.error('Failed to process event; message will be requeued', {
        event: 'notification.processing_failed',
        eventId,
        eventType,
        error: error instanceof Error ? error.message : String(error),
      });
      return 'requeue';
    }
  }

  private validateMessage(message: ConsumeMessage): ValidatedMessage | null {
    const eventType = message.fields.routingKey;
    const messageId = message.properties.messageId;

    if (eventType !== ORDER_CREATED_EVENT_TYPE) {
      this.logRejected('unexpected_routing_key', {
        eventType,
        messageId: typeof messageId === 'string' ? messageId : undefined,
      });
      return null;
    }

    if (typeof messageId !== 'string' || !UUID_PATTERN.test(messageId)) {
      this.logRejected('invalid_message_id', { eventType });
      return null;
    }

    let payload: unknown;

    try {
      payload = JSON.parse(message.content.toString('utf8'));
    } catch {
      this.logRejected('invalid_json', { eventId: messageId, eventType });
      return null;
    }

    if (!isOrderCreatedPayload(payload)) {
      this.logRejected('invalid_payload', { eventId: messageId, eventType });
      return null;
    }

    return {
      eventId: messageId,
      eventType,
      payload,
    };
  }

  private logOrderNotification(validated: ValidatedMessage): void {
    const { eventId, eventType, payload } = validated;

    this.logger.log(
      `Order notification: ${payload.quantity} x ${payload.productName} (order ${payload.orderId})`,
      {
        event: 'notification.order_created',
        eventId,
        eventType,
        orderId: payload.orderId,
        productName: payload.productName,
        quantity: payload.quantity,
      },
    );
  }

  private logRejected(reason: string, fields: Record<string, unknown>): void {
    this.logger.warn('Rejecting invalid message', {
      event: 'notification.message_rejected',
      reason,
      ...fields,
    });
  }
}
