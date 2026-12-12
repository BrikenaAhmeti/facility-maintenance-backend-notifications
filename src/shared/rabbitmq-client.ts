import { Injectable, Logger, type OnModuleDestroy } from '@nestjs/common';
import { connect, type ChannelModel } from 'amqplib';
import { SharedConfig } from './shared-config';

@Injectable()
export class RabbitMqClient implements OnModuleDestroy {
  private readonly logger = new Logger(RabbitMqClient.name);
  private connection?: Promise<ChannelModel>;
  private closing = false;

  constructor(private readonly config: SharedConfig) {}

  async connect() {
    if (this.closing) throw new Error('RabbitMQ client is shutting down');

    this.connection ??= connect(this.config.rabbitMqUrl, { timeout: 5_000 })
      .then((connection) => {
        connection.on('error', (error: Error) => this.logger.error(error));
        connection.once('close', () => {
          this.connection = undefined;
        });
        return connection;
      })
      .catch((error: unknown) => {
        this.connection = undefined;
        throw error;
      });
    return this.connection;
  }

  async createConfirmChannel() {
    const channel = await (await this.connect()).createConfirmChannel();
    channel.on('error', (error: Error) => this.logger.error(error));
    return channel;
  }

  async onModuleDestroy() {
    this.closing = true;
    const connection = await this.connection?.catch(() => undefined);
    if (connection && this.connection) await connection.close();
  }
}
