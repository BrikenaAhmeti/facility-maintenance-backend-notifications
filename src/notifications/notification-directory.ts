import { ForbiddenException, Injectable } from '@nestjs/common';
import { Database } from '../database/database';
import type { EmailRecipient, UserRole, UserStateEvent } from '../email/email-events';
import type { AuthenticatedUser } from '../shared/auth-decorators';
import type { EventEnvelope } from '../shared/event';
import type { ClientTeamEvent } from './notification-contracts';

export type NotificationUser = EmailRecipient & {
  _id: string;
  orgId: string | null;
  role: UserRole;
  active: boolean;
  occurredAt: Date;
  eventId: string;
};

type ClientTeam = {
  _id: string;
  revision: number;
  mode: 'self' | 'managed';
  supervisorIds: string[];
};

export function inboxOwner(user: AuthenticatedUser) {
  return { userId: user.sub, orgId: typeof user.orgId === 'string' ? user.orgId : null };
}

@Injectable()
export class NotificationDirectory {
  private indexes?: Promise<unknown>;

  constructor(private readonly database: Database) {}

  private async users() {
    const collection = (await this.database.connect()).collection<NotificationUser>(
      'notification_users',
    );
    this.indexes ??= Promise.all([
      collection.createIndex({ orgId: 1, role: 1, active: 1 }),
      collection.createIndex({ email: 1 }),
    ]).catch((error: unknown) => {
      this.indexes = undefined;
      throw error;
    });
    await this.indexes;
    return collection;
  }

  private async teams() {
    return (await this.database.connect()).collection<ClientTeam>('notification_client_teams');
  }

  async saveUser(event: EventEnvelope<UserStateEvent>) {
    const { userId, orgId, email, language, role, active } = event.data;
    const occurredAt = new Date(event.occurredAt);
    const record = {
      orgId: orgId ?? null,
      email: email.toLowerCase(),
      language,
      role,
      active: active && event.type !== 'UserDeactivated',
      occurredAt,
      eventId: event.eventId,
    };
    const users = await this.users();
    await users.updateOne({ _id: userId }, { $setOnInsert: record }, { upsert: true });
    await users.updateOne(
      {
        _id: userId,
        $or: [{ occurredAt: { $lt: occurredAt } }, { occurredAt, eventId: { $lt: event.eventId } }],
      },
      { $set: record },
    );
    return users.findOne({ _id: userId });
  }

  async saveTeam({ orgId, membershipRevision: revision, mode, active, members }: ClientTeamEvent) {
    const supervisorIds =
      active && mode === 'self'
        ? members
            .filter(
              (member) =>
                member.active &&
                member.status === 'active' &&
                member.role === 'client_technician' &&
                member.permissions.includes('manage_maintenance'),
            )
            .map(({ userId }) => userId)
        : [];
    const team = { revision, mode, supervisorIds };
    const teams = await this.teams();
    await teams.updateOne({ _id: orgId }, { $setOnInsert: team }, { upsert: true });
    await teams.updateOne({ _id: orgId, revision: { $lt: revision } }, { $set: team });
  }

  async checkSession(user: AuthenticatedUser, role?: UserRole) {
    const owner = inboxOwner(user);
    const known = await (await this.users()).findOne({ _id: owner.userId });
    if (
      known &&
      (!known.active ||
        known.orgId !== owner.orgId ||
        !user.roles.includes(known.role) ||
        (role && known.role !== role))
    ) {
      throw new ForbiddenException('Notification access is unavailable');
    }
    return owner;
  }

  async byIds(ids: readonly string[]) {
    return ids.length
      ? (await this.users()).find({ _id: { $in: [...ids] }, active: true }).toArray()
      : [];
  }

  async byEmail(email: string, orgId: string | null) {
    return (await this.users()).findOne({ email: email.toLowerCase(), orgId });
  }

  async admins(orgId: string | null) {
    return (await this.users())
      .find({
        orgId,
        role: orgId ? 'client_admin' : 'platform_admin',
        active: true,
      })
      .toArray();
  }

  async leads(clientId: string, team?: 'client' | 'platform') {
    const client = await (await this.teams()).findOne({ _id: clientId });
    if (team === 'platform' || (!team && client?.mode === 'managed')) {
      return (await this.users()).find({ orgId: null, role: 'dispatcher', active: true }).toArray();
    }
    if (!team && !client) return [];
    const supervisors = (await this.byIds(client?.supervisorIds ?? [])).filter(
      ({ orgId, role }) => orgId === clientId && role === 'client_technician',
    );
    return [...(await this.admins(clientId)), ...supervisors];
  }
}
