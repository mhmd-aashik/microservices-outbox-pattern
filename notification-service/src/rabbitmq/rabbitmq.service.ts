import {
  Injectable,
  Logger,
  type OnApplicationShutdown,
} from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { connect, type Channel, type ChannelModel, type ConsumeMessage } from 'amqplib';

const EXCHANGE_NAME = 'order.events';
const EXCHANGE_TYPE = 'topic';
const ROUTING_KEY = 'order.created';
const QUEUE_NAME = 'notification.orders';
const PREFETCH_COUNT = 1;
const RECONNECT_DELAY_MS = 5_000;

export type MessageOutcome = 'ack' | 'requeue' | 'reject';
export type MessageHandler = (message: ConsumeMessage) => Promise<MessageOutcome>;

function getErrorMessage(error: unknown): string {
  if (error instanceof AggregateError && error.errors.length > 0) {
    return error.errors.map(getErrorMessage).join('; ');
  }

  if (error instanceof Error) {
    return error.message || (error as NodeJS.ErrnoException).code || error.name;
  }

  return String(error);
}

@Injectable()
export class RabbitMQService implements OnApplicationShutdown {
  private readonly logger = new Logger(RabbitMQService.name);
  private readonly url: string;
  private connection: ChannelModel | null = null;
  private channel: Channel | null = null;
  private messageHandler: MessageHandler | null = null;
  private reconnectTimer: NodeJS.Timeout | null = null;
  private connecting = false;
  private isShuttingDown = false;

  constructor(configService: ConfigService) {
    this.url = configService.getOrThrow<string>('RABBITMQ_URL');
  }

  startConsuming(handler: MessageHandler): void {
    this.messageHandler = handler;
    void this.connect();
  }

  async onApplicationShutdown(): Promise<void> {
    this.isShuttingDown = true;

    if (this.reconnectTimer !== null) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }

    const channel = this.channel;
    const connection = this.connection;
    this.channel = null;
    this.connection = null;

    if (channel !== null) {
      await channel.close().catch((error: unknown) => {
        this.logger.warn('Error closing RabbitMQ channel', {
          event: 'rabbitmq.channel.close_failed',
          error: getErrorMessage(error),
        });
      });
    }

    if (connection !== null) {
      await connection.close().catch((error: unknown) => {
        this.logger.warn('Error closing RabbitMQ connection', {
          event: 'rabbitmq.connection.close_failed',
          error: getErrorMessage(error),
        });
      });
    }
  }

  private async connect(): Promise<void> {
    if (
      this.isShuttingDown ||
      this.connecting ||
      this.channel !== null ||
      this.messageHandler === null
    ) {
      return;
    }

    this.connecting = true;
    let connection: ChannelModel | null = null;

    try {
      connection = await connect(this.url);

      connection.on('error', (error) => {
        this.logger.error('RabbitMQ connection error', {
          event: 'rabbitmq.connection.error',
          error: getErrorMessage(error),
        });
      });
      connection.on('close', () => {
        if (this.connection === connection) {
          this.handleDisconnect('connection closed');
        }
      });

      if (this.isShuttingDown) {
        await connection.close().catch(() => undefined);
        return;
      }

      const channel = await connection.createChannel();

      channel.on('error', (error) => {
        this.logger.error('RabbitMQ channel error', {
          event: 'rabbitmq.channel.error',
          error: getErrorMessage(error),
        });
      });
      channel.on('close', () => {
        if (this.channel === channel) {
          this.handleDisconnect('channel closed');
        }
      });

      await channel.assertExchange(EXCHANGE_NAME, EXCHANGE_TYPE, { durable: true });
      await channel.assertQueue(QUEUE_NAME, { durable: true });
      await channel.bindQueue(QUEUE_NAME, EXCHANGE_NAME, ROUTING_KEY);
      await channel.prefetch(PREFETCH_COUNT);

      this.connection = connection;
      this.channel = channel;

      await channel.consume(
        QUEUE_NAME,
        (message) => {
          void this.handleMessage(channel, message);
        },
        { noAck: false },
      );

      this.logger.log('RabbitMQ consumer ready', {
        event: 'rabbitmq.consumer.ready',
        exchange: EXCHANGE_NAME,
        queue: QUEUE_NAME,
        routingKey: ROUTING_KEY,
        prefetch: PREFETCH_COUNT,
      });
    } catch (error) {
      this.connection = null;
      this.channel = null;

      if (connection !== null) {
        await connection.close().catch(() => undefined);
      }

      this.logger.warn('RabbitMQ connection failed; will retry', {
        event: 'rabbitmq.connect_failed',
        error: getErrorMessage(error),
        retryInMs: RECONNECT_DELAY_MS,
      });
      this.scheduleReconnect();
    } finally {
      this.connecting = false;
    }
  }

  private async handleMessage(
    channel: Channel,
    message: ConsumeMessage | null,
  ): Promise<void> {
    if (message === null) {
      this.logger.warn('RabbitMQ consumer was cancelled; reconnecting', {
        event: 'rabbitmq.consumer.cancelled',
      });
      this.handleDisconnect('consumer cancelled');
      return;
    }

    const handler = this.messageHandler;

    if (handler === null) {
      this.settleMessage(channel, message, 'requeue');
      return;
    }

    let outcome: MessageOutcome;

    try {
      outcome = await handler(message);
    } catch (error) {
      this.logger.error('Unexpected message handler error; requeueing message', {
        event: 'rabbitmq.message_handler_error',
        error: getErrorMessage(error),
      });
      outcome = 'requeue';
    }

    this.settleMessage(channel, message, outcome);
  }

  private settleMessage(
    channel: Channel,
    message: ConsumeMessage,
    outcome: MessageOutcome,
  ): void {
    const messageId = message.properties.messageId;

    try {
      if (outcome === 'ack') {
        channel.ack(message);
      } else if (outcome === 'requeue') {
        channel.nack(message, false, true);
      } else {
        channel.nack(message, false, false);
      }
    } catch (error) {
      this.logger.warn('Failed to settle RabbitMQ message', {
        event: 'rabbitmq.message_settle_failed',
        outcome,
        messageId: typeof messageId === 'string' ? messageId : undefined,
        error: getErrorMessage(error),
      });
    }
  }

  private handleDisconnect(reason: string): void {
    if (this.isShuttingDown) {
      return;
    }

    const connection = this.connection;
    this.connection = null;
    this.channel = null;

    if (connection !== null) {
      connection.close().catch(() => undefined);
    }

    this.logger.warn('RabbitMQ disconnected; scheduling reconnect', {
      event: 'rabbitmq.disconnected',
      reason,
      retryInMs: RECONNECT_DELAY_MS,
    });
    this.scheduleReconnect();
  }

  private scheduleReconnect(): void {
    if (this.isShuttingDown || this.reconnectTimer !== null) {
      return;
    }

    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = null;
      void this.connect();
    }, RECONNECT_DELAY_MS);
  }
}
