import { Injectable, NotFoundException } from '@nestjs/common';
import { createHash } from 'node:crypto';
import { AuditLog } from '../audit/audit-log';
import { Database } from '../database/database';
import type { EventEnvelope } from '../shared/event';
import { NotificationSocket } from './notification-socket';

export type Notice = { title: string; message: string; href?: string };
export type InboxScope = { userId: string; orgId: string | null };

type InboxEntry = InboxScope &
  Notice & {
    _id: string;
    eventId: string;
    type: string;
    createdAt: Date;
    readAt: Date | null;
    pushedAt: Date | null;
  };

export function notificationKey(eventId: string, recipient: string, channel: 'inbox' | 'email') {
  return createHash('sha256')
    .update(JSON.stringify([eventId, recipient, channel]))
    .digest('hex');
}

function inboxRecord({ _id: id, type, title, message, href, createdAt, readAt }: InboxEntry) {
  return {
    id,
    type,
    title,
    message,
    href,
    createdAt: createdAt.toISOString(),
    readAt: readAt?.toISOString() ?? null,
  };
}

@Injectable()
export class NotificationInbox {
  private indexes?: Promise<unknown>;

  constructor(
    private readonly database: Database,
    private readonly socket: NotificationSocket,
    private readonly audit: AuditLog,
  ) {}

  private async entries() {
    const entries = (await this.database.connect()).collection<InboxEntry>('notification_inbox');
    this.indexes ??= Promise.all([
      entries.createIndex({ userId: 1, orgId: 1, createdAt: -1, _id: -1 }),
      entries.createIndex({ userId: 1, orgId: 1, readAt: 1 }),
    ]).catch((error: unknown) => {
      this.indexes = undefined;
      throw error;
    });
    await this.indexes;
    return entries;
  }

  async add(
    scope: InboxScope,
    event: EventEnvelope,
    notice: Notice,
  ) {
    const entries = await this.entries();
    const id = notificationKey(event.eventId, scope.userId, 'inbox');
    const entry = await entries.findOneAndUpdate(
      { _id: id },
      {
        $setOnInsert: {
          ...scope,
          ...notice,
          eventId: event.eventId,
          type: event.type,
          createdAt: new Date(event.occurredAt),
          readAt: null,
          pushedAt: null,
        },
      },
      { upsert: true, returnDocument: 'after' },
    );
    if (entry) await this.audit.delivery(event, 'inbox', id, 'succeeded');
    if (entry && !entry.pushedAt) {
      await this.socket.publish(entry.userId);
      await entries.updateOne({ _id: id, pushedAt: null }, { $set: { pushedAt: new Date() } });
    }
  }

  async list(scope: InboxScope, page: number, pageSize: number) {
    const entries = await this.entries();
    const [rows, total] = await Promise.all([
      entries
        .find(scope)
        .sort({ createdAt: -1, _id: -1 })
        .skip((page - 1) * pageSize)
        .limit(pageSize)
        .toArray(),
      entries.countDocuments(scope),
    ]);
    return {
      data: rows.map(inboxRecord),
      meta: { page, pageSize, total, totalPages: Math.ceil(total / pageSize) },
    };
  }

  async unread(scope: InboxScope) {
    const unreadCount = await (await this.entries()).countDocuments({ ...scope, readAt: null });
    return { unreadCount };
  }

  async markRead(scope: InboxScope, id?: string) {
    const entries = await this.entries();
    const filter = id ? { ...scope, _id: id } : scope;
    const now = new Date();
    if (id) {
      const entry = await entries.findOneAndUpdate(
        filter,
        [{ $set: { readAt: { $ifNull: ['$readAt', now] } } }],
        { returnDocument: 'after' },
      );
      if (!entry) throw new NotFoundException('Notification not found');
    } else {
      await entries.updateMany({ ...filter, readAt: null }, { $set: { readAt: now } });
    }
    await this.socket.publish(scope.userId);
    return this.unread(scope);
  }
}
