import { Injectable, Logger, type OnModuleDestroy } from '@nestjs/common';
import { createConnection, mongo, type Connection } from 'mongoose';

@Injectable()
export class Database implements OnModuleDestroy {
  private readonly logger = new Logger(Database.name);
  private readonly client: mongo.MongoClient;
  private connection?: Promise<Connection>;
  private closing = false;

  constructor() {
    const url = process.env.MONGO_URL?.trim();
    if (!url) throw new Error('MONGO_URL is required');

    try {
      this.client = new mongo.MongoClient(url, {
        connectTimeoutMS: 2_000,
        serverSelectionTimeoutMS: 2_000,
      });
    } catch {
      throw new Error('MONGO_URL must be a MongoDB connection URL');
    }
  }

  async connect() {
    if (this.closing) throw new Error('Database is shutting down');

    this.connection ??= this.client
      .connect()
      .then(() =>
        createConnection()
          .on('error', (error: Error) => this.logger.error(error))
          .setClient(this.client),
      )
      .catch((error: unknown) => {
        this.connection = undefined;
        throw error;
      });

    return this.connection;
  }

  async ping() {
    const connection = await this.connect();
    await connection.getClient().db().command({ ping: 1 }, { timeoutMS: 2_000 });
  }

  async onModuleDestroy() {
    this.closing = true;
    const connection = await this.connection?.catch(() => undefined);
    if (connection) await connection.destroy();
    else await this.client.close();
  }
}
