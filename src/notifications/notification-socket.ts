import { Injectable, Logger, type OnModuleDestroy, type OnModuleInit } from '@nestjs/common';
import type { IncomingMessage, Server } from 'node:http';
import type { Duplex } from 'node:stream';
import { WebSocket, WebSocketServer } from 'ws';
import { verifyAccessToken } from '../shared/auth-guards';
import { isRecord } from '../shared/event';
import { RedisClient } from '../shared/redis-client';
import { SharedConfig } from '../shared/shared-config';
import { NotificationDirectory } from './notification-directory';

const updatesChannel = 'notification:inbox-updates';
const updateFrame = JSON.stringify({ type: 'notifications.updated' });
type Connection = { socket: WebSocket; alive: boolean };

@Injectable()
export class NotificationSocket implements OnModuleInit, OnModuleDestroy {
  private readonly logger = new Logger(NotificationSocket.name);
  private readonly subscriber;
  private readonly server = new WebSocketServer({
    noServer: true,
    path: '/ws',
    maxPayload: 1024,
    perMessageDeflate: false,
    handleProtocols: (protocols) => (protocols.has('notifications') ? 'notifications' : false),
  });
  private readonly clients = new Map<string, Set<Connection>>();
  private http?: Server;
  private heartbeat?: NodeJS.Timeout;
  private closing = false;

  constructor(
    private readonly redis: RedisClient,
    private readonly config: SharedConfig,
    private readonly directory: NotificationDirectory,
  ) {
    this.subscriber = redis.duplicate();
  }

  attach(http: Server) {
    this.http = http;
    http.on('upgrade', this.upgrade);
  }

  onModuleInit() {
    this.subscriber.on('error', () =>
      this.logger.warn('Notification updates are temporarily unavailable'),
    );
    this.subscriber.on('message', this.receive);
    this.subscriber.on('ready', () => {
      for (const userId of this.clients.keys()) this.update(userId);
    });
    void this.subscriber
      .subscribe(updatesChannel)
      .catch(() => this.logger.warn('Could not subscribe to notification updates'));
    this.heartbeat = setInterval(() => {
      for (const connections of this.clients.values()) {
        for (const client of connections) {
          if (!client.alive) client.socket.terminate();
          else if (client.socket.readyState === WebSocket.OPEN) {
            client.alive = false;
            client.socket.ping();
          }
        }
      }
    }, 25_000).unref();
  }

  onModuleDestroy() {
    this.closing = true;
    clearInterval(this.heartbeat);
    this.http?.off('upgrade', this.upgrade);
    this.subscriber.disconnect();
    for (const socket of this.server.clients) socket.terminate();
    this.server.close();
  }

  async publish(userId: string, inactive = false) {
    await this.redis.publish(updatesChannel, JSON.stringify({ userId, inactive }));
  }

  private readonly upgrade = (request: IncomingMessage, socket: Duplex, head: Buffer) => {
    socket.on('error', () => socket.destroy());
    void this.authenticate(request, socket, head);
  };

  private async authenticate(request: IncomingMessage, socket: Duplex, head: Buffer) {
    const deny = (status: string) =>
      socket.end('HTTP/1.1 ' + status + '\r\nConnection: close\r\nContent-Length: 0\r\n\r\n');
    if (request.url !== '/ws') return deny('404 Not Found');
    if (request.headers.origin && request.headers.origin !== this.config.corsOrigin)
      return deny('403 Forbidden');
    const protocols =
      request.headers['sec-websocket-protocol']?.split(',').map((item) => item.trim()) ?? [];
    const token =
      /^Bearer +(\S+)$/i.exec(request.headers.authorization ?? '')?.[1] ??
      (protocols.includes('notifications')
        ? protocols.find((protocol) => protocol.startsWith('bearer.'))?.slice('bearer.'.length)
        : undefined);
    if (!token) return deny('401 Unauthorized');

    try {
      const user = await verifyAccessToken(token, this.config);
      await this.directory.checkSession(user);
      if (socket.destroyed || this.closing) return socket.destroy();
      this.server.handleUpgrade(request, socket, head, (webSocket) => {
        const userId = user.sub;
        const client = { socket: webSocket, alive: true };
        const connections = this.clients.get(userId) ?? new Set<Connection>();
        connections.add(client);
        this.clients.set(userId, connections);
        const expiry = setTimeout(
          () => webSocket.close(1008, 'Access expired'),
          Math.min(2_147_483_647, user.exp * 1000 - Date.now()),
        ).unref();
        webSocket.on('error', () => webSocket.terminate());
        webSocket.on('message', () => webSocket.close(1008, 'Updates only'));
        webSocket.on('pong', () => {
          client.alive = true;
        });
        webSocket.once('close', () => {
          clearTimeout(expiry);
          connections.delete(client);
          if (!connections.size) this.clients.delete(userId);
        });
        webSocket.send(updateFrame);
      });
    } catch {
      if (!socket.destroyed) deny('401 Unauthorized');
    }
  }

  private readonly receive = (channel: string, message: string) => {
    if (channel !== updatesChannel) return;
    let value: unknown;
    try {
      value = JSON.parse(message);
    } catch {
      return;
    }
    if (!isRecord(value) || typeof value.userId !== 'string') return;
    if (value.inactive === true) {
      for (const { socket } of this.clients.get(value.userId) ?? [])
        socket.close(1008, 'Access unavailable');
    } else {
      this.update(value.userId);
    }
  };

  private update(userId: string) {
    for (const { socket } of this.clients.get(userId) ?? []) {
      if (socket.readyState === WebSocket.OPEN && socket.bufferedAmount === 0)
        socket.send(updateFrame);
    }
  }
}
