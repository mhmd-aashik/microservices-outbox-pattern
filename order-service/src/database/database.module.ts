import { Module } from '@nestjs/common';
import { DATABASE, databaseProviders } from './database.provider.js';

@Module({
  providers: databaseProviders,
  exports: [DATABASE],
})
export class DatabaseModule {}
