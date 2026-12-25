import { ForbiddenException, Injectable, UnauthorizedException } from '@nestjs/common';
import { isUUID } from 'class-validator';
import { Database } from '../database/database';
import type { EmailRecipient, UserRole, UserStateEvent } from '../email/email-events';
import type { AuthenticatedUser } from '../shared/auth-decorators';
import type { EventEnvelope } from '../shared/event';
import {
  clientRoles,
  platformRoles,
  type AccessMember,
  type ClientAccessEvent,
  type ClientTeamEvent,
  type PlatformAccessEvent,
} from './notification-contracts';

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

type AccessSnapshot = {
  revision: number;
  mode: ClientAccessEvent['mode'] | null;
  active: boolean;
  startsAt: string | null;
  expiresAt: string | null;
  grantExpiresAt: string | null;
  members: Pick<AccessMember, 'userId' | 'role' | 'active' | 'status' | 'unitIds'>[];
  occurredAt: Date;
};

function accessMember({ userId, role, active, status, unitIds }: AccessMember) {
  return {
    userId: userId.toLowerCase(),
    role,
    active,
    status,
    unitIds: normalizeUnits(unitIds) ?? [],
  };
}

function normalizeUnits(value: unknown) {
  if (!Array.isArray(value) || !value.every((unit): unit is string => typeof unit === 'string'))
    return;
  return [...new Set(value.map((unit) => unit.toLowerCase()))].sort();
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
      orgId: orgId?.toLowerCase() ?? null,
      email: email.toLowerCase(),
      language,
      role,
      active: active && event.type !== 'UserDeactivated',
      occurredAt,
      eventId: event.eventId,
    };
    const users = await this.users();
    const _id = userId.toLowerCase();
    await users.updateOne({ _id }, { $setOnInsert: record }, { upsert: true });
    await users.updateOne(
      {
        _id,
        $or: [{ occurredAt: { $lt: occurredAt } }, { occurredAt, eventId: { $lt: event.eventId } }],
      },
      { $set: record },
    );
    return users.findOne({ _id });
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

  saveClientAccess({ data, occurredAt }: EventEnvelope<ClientAccessEvent>) {
    return this.saveAccess('client:' + data.orgId.toLowerCase(), {
      revision: data.membershipRevision,
      mode: data.mode,
      active: data.active && !data.manualHold && !data.billingSuspendedAt,
      startsAt: data.startsAt,
      expiresAt: data.cancelAt ?? data.graceEndsAt ?? data.endsAt,
      grantExpiresAt: data.grantExpiresAt,
      members: data.members.map(accessMember),
      occurredAt: new Date(occurredAt),
    });
  }

  savePlatformAccess({ data, occurredAt }: EventEnvelope<PlatformAccessEvent>) {
    return this.saveAccess('platform:' + data.userId.toLowerCase(), {
      revision: data.membershipRevision,
      mode: null,
      active: data.active,
      startsAt: null,
      expiresAt: null,
      grantExpiresAt: null,
      members: [accessMember(data)],
      occurredAt: new Date(occurredAt),
    });
  }

  private async access() {
    return (await this.database.connect()).collection<{ _id: string; snapshot: AccessSnapshot }>(
      'notification_access',
    );
  }

  private async saveAccess(_id: string, snapshot: AccessSnapshot) {
    await (
      await this.access()
    ).updateOne(
      { _id },
      [
        {
          $set: {
            snapshot: {
              $cond: [
                { $gt: [snapshot.revision, { $ifNull: ['$snapshot.revision', -1] }] },
                { $literal: snapshot },
                '$snapshot',
              ],
            },
          },
        },
      ],
      { upsert: true, writeConcern: { w: 'majority' } },
    );
  }

  async checkSession(user: AuthenticatedUser, requiredRole?: UserRole) {
    const now = Date.now();
    if (typeof user.exp !== 'number' || !Number.isFinite(user.exp) || user.exp * 1000 <= now) {
      throw new UnauthorizedException('Notification access expired');
    }
    let orgId = null;
    if (user.orgId != null) {
      if (typeof user.orgId !== 'string' || !isUUID(user.orgId)) {
        throw new ForbiddenException('Notification membership is unavailable');
      }
      orgId = user.orgId.toLowerCase();
    }
    const [role] = user.roles;
    if (
      !isUUID(user.sub) ||
      user.roles.length !== 1 ||
      (requiredRole && role !== requiredRole) ||
      !(orgId ? clientRoles : platformRoles).some((candidate) => candidate === role)
    ) {
      throw new ForbiddenException('Notification membership is unavailable');
    }
    const userId = user.sub.toLowerCase();
    const key = orgId ? 'client:' + orgId : 'platform:' + userId;
    const [scope, known] = await Promise.all([
      (await this.access()).findOne({ _id: key }),
      (await this.users()).findOne({ _id: userId }),
    ]);
    const snapshot = scope?.snapshot;
    const member = snapshot?.members.find((entry) => entry.userId === userId);
    const expiresAt = Math.min(
      user.exp * 1000,
      snapshot?.expiresAt ? Date.parse(snapshot.expiresAt) : Infinity,
      snapshot?.grantExpiresAt ? Date.parse(snapshot.grantExpiresAt) : Infinity,
    );
    if (
      !snapshot?.active ||
      !member?.active ||
      member.status !== 'active' ||
      (snapshot.startsAt && Date.parse(snapshot.startsAt) > now) ||
      expiresAt <= now ||
      (known && known.occurredAt >= snapshot.occurredAt && (!known.active || known.orgId !== orgId))
    ) {
      throw new ForbiddenException('Notification membership is unavailable');
    }
    if (
      role !== member.role ||
      (user.mode !== undefined && user.mode !== snapshot.mode) ||
      (user.membershipRevision !== undefined && user.membershipRevision !== snapshot.revision) ||
      (role === 'client_user' &&
        JSON.stringify(normalizeUnits(user.unitIds)) !== JSON.stringify(member.unitIds)) ||
      (known && known.occurredAt >= snapshot.occurredAt && role !== known.role)
    ) {
      throw new UnauthorizedException('Refresh the access token for the current membership');
    }
    return { owner: { userId, orgId }, expiresAt };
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
