import {
  Injectable,
  Logger,
  type OnApplicationShutdown,
  type OnModuleInit,
} from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { connect, type ChannelModel, type ConfirmChannel, type Message } from 'amqplib';

const EXCHANGE_NAME = 'order.events';
const EXCHANGE_TYPE = 'topic';
const ROUTING_KEY = 'order.created';
const QUEUE_NAME = 'notification.orders';
const RECONNECT_DELAY_MS = 5_000;

export interface PublishMessage {
  eventId: string;
  routingKey: string;
  payload: unknown;
}

interface PendingPublish {
  resolve: () => void;
  reject: (error: Error) => void;
}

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
export class RabbitMQService implements OnModuleInit, OnApplicationShutdown {
  private readonly logger = new Logger(RabbitMQService.name);
  private readonly url: string;
  private readonly pendingPublishes = new Map<string, PendingPublish>();
  private connection: ChannelModel | null = null;
  private channel: ConfirmChannel | null = null;
  private reconnectTimer: NodeJS.Timeout | null = null;
  private connecting = false;
  private isShuttingDown = false;

  constructor(configService: ConfigService) {
    this.url = configService.getOrThrow<string>('RABBITMQ_URL');
  }

  onModuleInit(): void {
    void this.connect();
  }

  async publish(message: PublishMessage): Promise<void> {
    const channel = this.channel;

    if (channel === null) {
      throw new Error('RabbitMQ is not connected');
    }

    if (this.pendingPublishes.has(message.eventId)) {
      throw new Error(`A message with eventId "${message.eventId}" is already awaiting confirmation`);
    }

    const content = Buffer.from(JSON.stringify(message.payload));

    await new Promise<void>((resolve, reject) => {
      const pending: PendingPublish = { resolve, reject };
      this.pendingPublishes.set(message.eventId, pending);

      try {
        channel.publish(
          EXCHANGE_NAME,
          message.routingKey,
          content,
          {
            persistent: true,
            mandatory: true,
            contentType: 'application/json',
            messageId: message.eventId,
            type: message.routingKey,
          },
          (error) => {
            if (this.pendingPublishes.get(message.eventId) !== pending) {
              return;
            }

            this.pendingPublishes.delete(message.eventId);

            if (error) {
              reject(error instanceof Error ? error : new Error(String(error)));
              return;
            }

            resolve();
          },
        );
      } catch (error) {
        this.pendingPublishes.delete(message.eventId);
        reject(error instanceof Error ? error : new Error(String(error)));
      }
    });
  }

  async onApplicationShutdown(): Promise<void> {
    this.isShuttingDown = true;

    if (this.reconnectTimer !== null) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }

    this.rejectPendingPublishes(new Error('RabbitMQ service is shutting down'));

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
    if (this.isShuttingDown || this.connecting || this.channel !== null) {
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

      const channel = await connection.createConfirmChannel();
      await channel.assertExchange(EXCHANGE_NAME, EXCHANGE_TYPE, { durable: true });
      await channel.assertQueue(QUEUE_NAME, { durable: true });
      await channel.bindQueue(QUEUE_NAME, EXCHANGE_NAME, ROUTING_KEY);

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
      channel.on('return', (message) => {
        this.handleReturnedMessage(message);
      });

      this.connection = connection;
      this.channel = channel;

      this.logger.log('RabbitMQ connected', {
        event: 'rabbitmq.connected',
        exchange: EXCHANGE_NAME,
        queue: QUEUE_NAME,
        routingKey: ROUTING_KEY,
      });
    } catch (error) {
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

  private handleDisconnect(reason: string): void {
    if (this.isShuttingDown) {
      return;
    }

    const connection = this.connection;
    this.connection = null;
    this.channel = null;
    this.rejectPendingPublishes(new Error('RabbitMQ connection lost before broker confirmation'));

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

  private handleReturnedMessage(message: Message): void {
    const messageId = message.properties.messageId;

    if (typeof messageId !== 'string') {
      return;
    }

    const pending = this.pendingPublishes.get(messageId);

    if (pending === undefined) {
      return;
    }

    this.pendingPublishes.delete(messageId);
    pending.reject(new Error(`Message "${messageId}" was returned as unroutable`));
  }

  private rejectPendingPublishes(error: Error): void {
    const pendingPublishes = [...this.pendingPublishes.values()];
    this.pendingPublishes.clear();

    for (const pending of pendingPublishes) {
      pending.reject(error);
    }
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
