import { Injectable } from '@nestjs/common';
import { Database } from '../database/database';
import { InvalidEventError } from '../shared/event';
import type { EmailRecipient, PaymentFailedEvent, PaymentSucceededEvent } from './email-events';

type Buyer = EmailRecipient & { registrationRequestId: string };

export type PaymentMail =
  | { type: 'PaymentSucceeded'; data: PaymentSucceededEvent }
  | { type: 'PaymentFailed'; data: PaymentFailedEvent };

type RegistrationRecipient = {
  _id: string;
  email: Buyer['email'];
  language: Buyer['language'];
};

export type PendingPayment = {
  _id: string;
  eventId: string;
  registrationRequestId: string;
  payment: PaymentMail;
};

@Injectable()
export class RegistrationEmailStore {
  constructor(private readonly database: Database) {}

  private async recipients() {
    return (await this.database.connect()).collection<RegistrationRecipient>(
      'registration_email_recipients',
    );
  }

  private async pending() {
    return (await this.database.connect()).collection<PendingPayment>('pending_payment_emails');
  }

  async rememberBuyer({ registrationRequestId, email, language }: Buyer) {
    const buyer = await (
      await this.recipients()
    ).findOneAndUpdate(
      { _id: registrationRequestId },
      { $setOnInsert: { email, language } },
      { upsert: true, returnDocument: 'after' },
    );
    if (!buyer || buyer.email !== email || buyer.language !== language) {
      throw new InvalidEventError('Conflicting registration email recipient');
    }
    return buyer;
  }

  async buyer(registrationRequestId: string) {
    return (await this.recipients()).findOne({ _id: registrationRequestId });
  }

  async queuePayment(eventId: string, payment: PaymentMail) {
    const { type, data } = payment;
    const { registrationRequestId, invoiceId, paymentAttemptId, amountCents } = data;
    const id = type + ':' + (type === 'PaymentSucceeded' ? invoiceId : paymentAttemptId);
    const saved = await (
      await this.pending()
    ).findOneAndUpdate(
      { _id: id },
      { $setOnInsert: { eventId, registrationRequestId, payment } },
      { upsert: true, returnDocument: 'after' },
    );
    if (
      !saved ||
      saved.registrationRequestId !== registrationRequestId ||
      saved.payment.data.invoiceId !== invoiceId ||
      saved.payment.data.paymentAttemptId !== paymentAttemptId ||
      saved.payment.data.amountCents !== amountCents
    ) {
      throw new InvalidEventError('Conflicting payment email');
    }
    return saved;
  }

  async pendingFor(registrationRequestId: string) {
    return (await this.pending()).find({ registrationRequestId }).toArray();
  }

  async removePayment(id: string) {
    await (await this.pending()).deleteOne({ _id: id });
  }
}
