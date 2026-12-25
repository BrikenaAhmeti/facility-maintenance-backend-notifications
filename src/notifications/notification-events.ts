import { Injectable } from '@nestjs/common';
import type { ClassConstructor } from 'class-transformer';
import { AuditLog } from '../audit/audit-log';
import { EmailConfig } from '../email/email-config';
import { EmailDeliveryError } from '../email/email-delivery';
import {
  UserStateEvent,
  type EmailRecipient,
  type RegistrationSubmittedEvent,
} from '../email/email-events';
import { InvalidEventError, type EventEnvelope } from '../shared/event';
import { eventSubscription } from '../shared/event-subscription';
import {
  ClientAccessEvent,
  ClientTeamEvent,
  PlatformAccessEvent,
  SubscriptionFailureEvent,
  SubscriptionNoticeEvent,
  SubscriptionRecoveryEvent,
  SubscriptionRestoredEvent,
  WorkOrderChangeEvent,
  WorkOrderEscalationEvent,
  WorkOrderMessageEvent,
  WorkOrderOfferEvent,
} from './notification-contracts';
import { finishDeliveries, NotificationDelivery } from './notification-delivery';
import { NotificationDirectory, type NotificationUser } from './notification-directory';
import { NotificationSocket } from './notification-socket';
import { notificationText, type NoticeKind } from './notification-templates';

export function serviceSubscription<T extends object>(
  producer: 'identity' | 'maintenance',
  type: string,
  schema: ClassConstructor<T>,
  handle: (event: EventEnvelope<T>) => Promise<unknown> | void,
  version = 1,
) {
  return eventSubscription(type, version, schema, async (event) => {
    if (event.producer !== producer)
      throw new InvalidEventError('Unexpected notification event producer');
    try {
      await handle(event);
    } catch (error) {
      if (error instanceof InvalidEventError || error instanceof EmailDeliveryError) throw error;
      throw new Error(`Notification processing failed for ${type} v${version}`, { cause: error });
    }
  });
}

const workOrderChanges = [
  'WorkOrderCreated',
  'WorkOrderAssigned',
  'WorkOrderAcknowledged',
  'WorkOrderStatusChanged',
  'WorkOrderConfirmed',
  'WorkOrderCancelled',
  'WorkOrderReopened',
] as const;

function workOrderNotice(type: (typeof workOrderChanges)[number], status: string): NoticeKind {
  switch (type) {
    case 'WorkOrderCreated':
      return 'reported';
    case 'WorkOrderAssigned':
      return 'assigned';
    case 'WorkOrderAcknowledged':
      return 'acknowledged';
    case 'WorkOrderConfirmed':
      return 'confirmed';
    case 'WorkOrderCancelled':
      return 'cancelled';
    case 'WorkOrderReopened':
      return 'returned';
    case 'WorkOrderStatusChanged':
      if (status === 'en_route') return 'enRoute';
      if (status === 'waiting_parts') return 'waitingParts';
      return status === 'done' ? 'done' : 'inProgress';
  }
}

function technicianFor(user: NotificationUser, clientId: string) {
  return (
    (user.orgId === clientId && user.role === 'client_technician') ||
    (user.orgId === null && user.role === 'our_technician')
  );
}

function participantFor(user: NotificationUser, clientId: string) {
  return (
    user.orgId === clientId ||
    (user.orgId === null && ['our_technician', 'dispatcher', 'platform_admin'].includes(user.role))
  );
}

@Injectable()
export class NotificationEvents {
  constructor(
    private readonly directory: NotificationDirectory,
    private readonly delivery: NotificationDelivery,
    private readonly socket: NotificationSocket,
    private readonly config: EmailConfig,
    private readonly audit: AuditLog,
  ) {}

  subscriptions() {
    return [
      ...['UserUpdated', 'UserDeactivated'].map((type) =>
        serviceSubscription('identity', type, UserStateEvent, (event) => this.projectUser(event)),
      ),
      serviceSubscription('identity', 'ClientTeamSnapshot', ClientTeamEvent, ({ data }) =>
        this.directory.saveTeam(data),
      ),
      serviceSubscription('identity', 'ClientAccessSnapshot', ClientAccessEvent, async (event) => {
        await this.directory.saveClientAccess(event);
        await this.socket.membershipChanged({ orgId: event.data.orgId.toLowerCase() });
      }),
      serviceSubscription(
        'identity',
        'PlatformTeamMemberSnapshot',
        PlatformAccessEvent,
        async (event) => {
          await this.directory.savePlatformAccess(event);
          await this.socket.membershipChanged({ userId: event.data.userId.toLowerCase() });
        },
      ),
      serviceSubscription('maintenance', 'WorkOrderOffered', WorkOrderOfferEvent, (event) =>
        this.offer(event),
      ),
      ...workOrderChanges.map((type) =>
        serviceSubscription('maintenance', type, WorkOrderChangeEvent, (event) =>
          this.workOrderChanged(type, event),
        ),
      ),
      ...(['WorkOrderCoverageEscalated', 'WorkOrderUrgentOfferEscalated'] as const).map((type) =>
        serviceSubscription('maintenance', type, WorkOrderEscalationEvent, async (event) =>
          this.delivery.users(
            event,
            type === 'WorkOrderUrgentOfferEscalated' ? 'urgent' : 'coverage',
            await this.directory.leads(event.data.clientId, event.data.team),
            'work-orders/' + event.data.workOrderId,
          ),
        ),
      ),
      serviceSubscription(
        'maintenance',
        'WorkOrderMessagePosted',
        WorkOrderMessageEvent,
        async (event) => {
          const { authorId, participantIds, clientId, workOrderId } = event.data;
          const users = await this.directory.byIds(participantIds.filter((id) => id !== authorId));
          await this.delivery.users(
            event,
            'message',
            users.filter((user) => participantFor(user, clientId)),
            'work-orders/' + workOrderId,
          );
        },
      ),
      serviceSubscription(
        'identity',
        'SubscriptionRenewalFailed',
        SubscriptionFailureEvent,
        (event) => {
          if (event.data.organizationId !== event.data.orgId)
            throw new InvalidEventError('Conflicting subscription organization');
          return this.renewal(event, 'renewalFailure');
        },
        2,
      ),
      serviceSubscription(
        'identity',
        'SubscriptionRenewalWarning',
        SubscriptionNoticeEvent,
        (event) => this.renewal(event, 'renewalWarning'),
      ),
      serviceSubscription(
        'identity',
        'SubscriptionAccessSuspended',
        SubscriptionNoticeEvent,
        (event) => this.renewal(event, 'suspended'),
      ),
      serviceSubscription(
        'identity',
        'SubscriptionAccessRestored',
        SubscriptionRestoredEvent,
        (event) =>
          this.renewal(
            event,
            event.data.accessActive && !event.data.manualHold ? 'restored' : 'manualHold',
          ),
      ),
      serviceSubscription(
        'identity',
        'SubscriptionRecoveryRequested',
        SubscriptionRecoveryEvent,
        (event) => this.recover(event),
      ),
    ];
  }

  async projectUser(event: EventEnvelope<UserStateEvent>) {
    const user = await this.directory.saveUser(event);
    if (user) await this.socket.membershipChanged({ userId: user._id });
  }

  async application(event: EventEnvelope<RegistrationSubmittedEvent>) {
    const { email, language, registrationRequestId } = event.data;
    const admins = (await this.directory.admins(null)).filter(
      (user) => user.email !== email.toLowerCase(),
    );
    await finishDeliveries([
      this.delivery.send(
        { ...event, eventId: event.type + ':' + registrationRequestId },
        'application',
        [{ email, language, contact: true }],
      ),
      this.delivery.users(
        event,
        'applicationStaff',
        admins,
        'admin/registrations',
        this.config.intakeAddress,
      ),
    ]);
  }

  async paymentFailure(event: EventEnvelope) {
    await this.delivery.users(
      event,
      'paymentFailure',
      await this.directory.admins(null),
      'admin/registrations',
    );
  }

  private async offer(event: EventEnvelope<WorkOrderOfferEvent>) {
    const { recipientIds, clientId } = event.data;
    const eligible = (await this.directory.byIds(recipientIds)).filter((user) =>
      technicianFor(user, clientId),
    );
    const team = eligible.length
      ? eligible.some(({ orgId }) => orgId === clientId)
        ? 'client'
        : 'platform'
      : undefined;
    const leads = await this.directory.leads(clientId, team);
    await this.delivery.users(event, 'offer', [...eligible, ...leads], 'work-orders');
  }

  private async workOrderChanged(
    type: (typeof workOrderChanges)[number],
    event: EventEnvelope<WorkOrderChangeEvent>,
  ) {
    const { reporterId, clientId, previousAssigneeId, workOrderId, status, team } = event.data;
    const [owners, explicit] = await Promise.all([
      this.directory.admins(clientId),
      this.directory.byIds([
        reporterId,
        ...(type === 'WorkOrderReopened' && previousAssigneeId ? [previousAssigneeId] : []),
      ]),
    ]);
    const reporter = explicit.find(
      (user) => user._id === reporterId && participantFor(user, clientId),
    );
    const adminRecipients = type === 'WorkOrderReopened' ? await this.directory.admins(null) : [];
    const former =
      type === 'WorkOrderReopened'
        ? explicit.find(
            (user) =>
              user._id === previousAssigneeId &&
              technicianFor(user, clientId) &&
              (team === 'platform' ? user.orgId === null : user.orgId === clientId),
          )
        : undefined;
    const targets = [...(reporter ? [reporter] : []), ...owners, ...adminRecipients].map(
      (user) => ({
        ...user,
        user,
        href: 'work-orders/' + workOrderId,
      }),
    );
    if (former) targets.push({ ...former, user: former, href: 'work-orders' });
    await this.delivery.send(event, workOrderNotice(type, status), targets);
  }

  private async recipient(contact: EmailRecipient, orgId: string | null, href?: string) {
    const user = await this.directory.byEmail(contact.email, orgId);
    return { ...contact, user, href, contact: true };
  }

  private async renewal(event: EventEnvelope<SubscriptionNoticeEvent>, kind: NoticeKind) {
    const { payer, staff, orgId } = event.data;
    const recipients = await Promise.all([
      this.recipient(payer, orgId, 'client/billing'),
      ...staff.map((contact) => this.recipient(contact, null, 'admin/clients/' + orgId)),
    ]);
    await this.delivery.send(event, kind, recipients);
  }

  private async recover(event: EventEnvelope<SubscriptionRecoveryEvent>) {
    await this.audit.recoveryRequested(event);
    const { orgId, language, token, subscriptionId, expiresAt } = event.data;
    const recipient = await this.recipient(event.data, orgId, 'client/billing');
    const link = new URL('subscription-recovery', this.config.webAppUrl);
    link.searchParams.set('subscriptionId', subscriptionId);
    link.searchParams.set('token', token);
    const notice = notificationText(language, 'recovery');
    await finishDeliveries([
      this.delivery.send(event, 'recovery', [recipient], {
        subject: notice.title,
        text: notice.message,
        expiresAt,
        links: [{ label: notice.title, href: link.href }],
      }),
      this.delivery.users(
        event,
        'recoveryStaff',
        await this.directory.admins(null),
        'admin/clients/' + orgId,
      ),
    ]);
  }
}
