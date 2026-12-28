import 'reflect-metadata';
import { ConsoleLogger, ValidationPipe } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { AppModule } from './app.module.js';

const DEFAULT_PORT = 4001;
const SERVICE_NAME = 'order-service';

function getPort(): number {
  const rawPort = process.env.PORT;

  if (rawPort === undefined) {
    return DEFAULT_PORT;
  }

  const port = Number(rawPort);

  if (!Number.isInteger(port) || port < 1 || port > 65535) {
    throw new Error(`Invalid PORT "${rawPort}": expected an integer from 1 to 65535`);
  }

  return port;
}

async function bootstrap(): Promise<void> {
  const port = getPort();
  const logger = new ConsoleLogger({
    context: 'Bootstrap',
    json: true,
    flattenParams: true,
  });
  const app = await NestFactory.create(AppModule, { logger });
  app.enableShutdownHooks();
  app.useGlobalPipes(
    new ValidationPipe({
      whitelist: true,
      forbidNonWhitelisted: true,
      transform: true,
    }),
  );

  await app.listen(port);
  logger.log('Service started', {
    event: 'service.started',
    service: SERVICE_NAME,
    port,
  });
}

try {
  await bootstrap();
} catch (error) {
  const logger = new ConsoleLogger({
    context: 'Bootstrap',
    json: true,
    flattenParams: true,
  });

  logger.error('Service failed to start', {
    event: 'service.start_failed',
    service: SERVICE_NAME,
    error: error instanceof Error ? error.message : String(error),
    stack: error instanceof Error ? error.stack : undefined,
  });
  process.exit(1);
}
