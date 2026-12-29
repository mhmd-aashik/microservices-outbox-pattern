import {
  Inject,
  Injectable,
  Logger,
  Module,
  type OnApplicationShutdown,
  type Provider,
} from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { drizzle, type NodePgDatabase } from 'drizzle-orm/node-postgres';
import { Pool } from 'pg';
import * as schema from './schema/processed-events.schema.js';

export const DATABASE = Symbol('DATABASE');

export type Database = NodePgDatabase<typeof schema> & { $client: Pool };

@Injectable()
class DatabaseLifecycle implements OnApplicationShutdown {
  constructor(@Inject(DATABASE) private readonly db: Database) {}

  async onApplicationShutdown(): Promise<void> {
    await this.db.$client.end();
  }
}

const databaseProviders: Provider[] = [
  {
    provide: DATABASE,
    inject: [ConfigService],
    useFactory: (configService: ConfigService): Database => {
      const logger = new Logger('DatabaseProvider');
      const pool = new Pool({
        connectionString: configService.getOrThrow<string>('DATABASE_URL'),
        max: 10,
        idleTimeoutMillis: 30_000,
        connectionTimeoutMillis: 5_000,
      });

      pool.on('error', (error) => {
        logger.error('Unexpected PostgreSQL pool error', {
          event: 'database.pool.error',
          error: error.message,
        });
      });

      return drizzle(pool, { schema });
    },
  },
  DatabaseLifecycle,
];

@Module({
  providers: databaseProviders,
  exports: [DATABASE],
})
export class DatabaseModule {}
