import { Inject, Injectable } from '@nestjs/common';
import { desc } from 'drizzle-orm';
import { DATABASE, type Database } from '../database/database.provider.js';
import { orders, outboxEvents, type Order } from '../database/schema/index.js';
import type { CreateOrderDto } from './dto/create-order.dto.js';

const ORDER_CREATED_EVENT_TYPE = 'order.created';

@Injectable()
export class OrdersService {
  constructor(@Inject(DATABASE) private readonly db: Database) {}

  async create(createOrderDto: CreateOrderDto): Promise<Order> {
    return this.db.transaction(async (tx) => {
      const [createdOrder] = await tx
        .insert(orders)
        .values({
          productName: createOrderDto.productName,
          quantity: createOrderDto.quantity,
        })
        .returning();

      if (createdOrder === undefined) {
        throw new Error('Order insert returned no row');
      }

      await tx.insert(outboxEvents).values({
        eventType: ORDER_CREATED_EVENT_TYPE,
        payload: {
          orderId: createdOrder.id,
          productName: createdOrder.productName,
          quantity: createdOrder.quantity,
        },
        status: 'pending',
      });

      return createdOrder;
    });
  }

  findAll(): Promise<Order[]> {
    return this.db.select().from(orders).orderBy(desc(orders.createdAt));
  }
}
