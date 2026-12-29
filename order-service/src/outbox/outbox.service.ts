import { Inject, Injectable } from '@nestjs/common';
import { and, asc, desc, eq, sql } from 'drizzle-orm';
import { DATABASE, type Database } from '../database/database.provider.js';
import { outboxEvents, type OutboxEvent } from '../database/schema/index.js';

const PENDING_BATCH_SIZE = 10;

@Injectable()
export class OutboxService {
  constructor(@Inject(DATABASE) private readonly db: Database) {}

  findPending(): Promise<OutboxEvent[]> {
    return this.db
      .select()
      .from(outboxEvents)
      .where(eq(outboxEvents.status, 'pending'))
      .orderBy(asc(outboxEvents.createdAt))
      .limit(PENDING_BATCH_SIZE);
  }

  findAll(): Promise<OutboxEvent[]> {
    return this.db.select().from(outboxEvents).orderBy(desc(outboxEvents.createdAt));
  }

  async markPublished(eventId: string): Promise<void> {
    await this.db
      .update(outboxEvents)
      .set({
        status: 'published',
        publishedAt: new Date(),
        lastError: null,
      })
      .where(and(eq(outboxEvents.id, eventId), eq(outboxEvents.status, 'pending')));
  }

  async markFailed(eventId: string, errorMessage: string): Promise<void> {
    await this.db
      .update(outboxEvents)
      .set({
        status: 'pending',
        retryCount: sql`${outboxEvents.retryCount} + 1`,
        lastError: errorMessage,
      })
      .where(and(eq(outboxEvents.id, eventId), eq(outboxEvents.status, 'pending')));
  }
}
