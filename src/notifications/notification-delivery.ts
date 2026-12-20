import { Injectable } from '@nestjs/common';
import { EmailConfig } from '../email/email-config';
import { EmailDelivery } from '../email/email-delivery';
import type { EmailRecipient } from '../email/email-events';
import type { EmailContent } from '../email/email-templates';
import { InvalidEventError, type EventEnvelope } from '../shared/event';
import type { NotificationUser } from './notification-directory';
import { NotificationInbox, notificationKey } from './notification-inbox';
import { notificationText, type NoticeKind } from './notification-templates';

type Destination = EmailRecipient & {
  user?: NotificationUser | null;
  href?: string;
  mail?: boolean;
  contact?: boolean;
};

export async function finishDeliveries(actions: Promise<unknown>[]) {
  const failures = (await Promise.allSettled(actions)).filter(
    (result): result is PromiseRejectedResult => result.status === 'rejected',
  );
  const failure =
    failures.find(({ reason }) => !(reason instanceof InvalidEventError)) ?? failures[0];
  if (failure) throw failure.reason;
}

@Injectable()
export class NotificationDelivery {
  constructor(
    private readonly inbox: NotificationInbox,
    private readonly email: EmailDelivery,
    private readonly config: EmailConfig,
  ) {}

  users(
    event: EventEnvelope,
    kind: NoticeKind,
    users: NotificationUser[],
    href?: string,
    intake?: string,
  ) {
    return this.send(
      event,
      kind,
      users.map((user) => ({
        ...user,
        user,
        href,
        mail: user.email !== intake?.toLowerCase(),
      })),
    );
  }

  send(
    event: EventEnvelope,
    kind: NoticeKind,
    destinations: Destination[],
    emailOverride?: EmailContent,
  ) {
    const inboxUsers = new Set<string>();
    const addresses = new Set<string>();
    const actions: Promise<unknown>[] = [];
    for (const destination of destinations) {
      const { user, language, href, email, contact, mail = true } = destination;
      const notice = notificationText(language, kind, href);
      if (user && !inboxUsers.has(user._id)) {
        inboxUsers.add(user._id);
        actions.push(this.inbox.add({ userId: user._id, orgId: user.orgId }, event, notice));
      }
      const address = email.toLowerCase();
      if (!mail || addresses.has(address)) continue;
      addresses.add(address);
      const id = notificationKey(
        event.eventId,
        !contact && user ? user._id : 'email:' + address,
        'email',
      );
      actions.push(
        this.email.sendNotification(
          id,
          event.type,
          email,
          language,
          emailOverride ?? {
            subject: notice.title,
            text: notice.message,
            links: href
              ? [
                  {
                    label: language === 'sq' ? 'Hapni DomusCare' : 'Open DomusCare',
                    href: new URL(href, this.config.webAppUrl).href,
                  },
                ]
              : undefined,
          },
        ),
      );
    }
    return finishDeliveries(actions);
  }
}
