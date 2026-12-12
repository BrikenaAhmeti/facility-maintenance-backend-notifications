import { Injectable } from '@nestjs/common';
import { createPublicKey, type KeyObject } from 'node:crypto';

function requiredEnv(name: string) {
  const value = process.env[name]?.trim();
  if (!value) throw new Error(`${name} is required`);
  return value;
}

function readUrl(name: string, protocols: readonly string[]) {
  const url = URL.parse(requiredEnv(name));
  if (!url?.hostname || !protocols.includes(url.protocol)) {
    throw new Error(`${name} must use one of these protocols: ${protocols.join(', ')}`);
  }
  return url;
}

function readCorsOrigin() {
  const url = readUrl('CORS_ORIGIN', ['http:', 'https:']);
  if (url.username || url.password || url.pathname !== '/' || url.search || url.hash) {
    throw new Error('CORS_ORIGIN must be an HTTP origin');
  }
  return url.origin;
}

function readJwtPublicKey() {
  const pem = requiredEnv('JWT_PUBLIC_KEY').replace(/\\n/g, '\n');
  let key: KeyObject;
  try {
    key = createPublicKey(pem);
  } catch {
    throw new Error('JWT_PUBLIC_KEY must be a PEM-encoded RSA public key');
  }

  if (key.asymmetricKeyType !== 'rsa' || (key.asymmetricKeyDetails?.modulusLength ?? 0) < 2048) {
    throw new Error('JWT_PUBLIC_KEY must be an RSA public key of at least 2048 bits');
  }
  return key;
}

function readRabbitMqUrl() {
  const url = readUrl('RABBITMQ_URL', ['amqp:', 'amqps:']);
  const tls = process.env.RABBITMQ_TLS?.trim();
  if (tls && tls !== 'true' && tls !== 'false') {
    throw new Error('RABBITMQ_TLS must be true or false');
  }
  if (tls === 'true') url.protocol = 'amqps:';
  return url.href;
}

@Injectable()
export class SharedConfig {
  readonly jwtPublicKey = readJwtPublicKey();
  readonly corsOrigin = readCorsOrigin();
  readonly redisUrl = readUrl('REDIS_URL', ['redis:', 'rediss:']).href;
  readonly rabbitMqUrl = readRabbitMqUrl();
}
