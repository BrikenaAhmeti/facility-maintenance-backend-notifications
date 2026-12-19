import type { EmailLanguage, OrganizationType } from './email-events';

type Link = { label: string; href: string };
export type EmailContent = {
  subject: string;
  text: string;
  links?: Link[];
  expiresAt?: string;
};

type ActivationLinks = { web: string; app?: string };
type Templates = {
  verification(link: string, code?: string): EmailContent;
  approval(links: ActivationLinks, activate?: boolean): EmailContent;
  rejection(reason?: string): EmailContent;
  invitation(links: ActivationLinks): EmailContent;
  passwordReset(code: string, link: string): EmailContent;
  registrationSubmitted(
    email: string,
    type: OrganizationType,
    id: string,
    link: string,
  ): EmailContent;
  clientActivated(name: string, email: string, id: string, link: string): EmailContent;
  paymentReceipt(amountCents: number, invoiceId: string, receiptId: string): EmailContent;
  paymentFailed(reason: 'declined' | 'cancelled', invoiceId: string, link: string): EmailContent;
};

const clientTypes = {
  en: { private: 'Private client', building: 'Building', business: 'Business' },
  sq: { private: 'Klient privat', building: 'Ndërtesë', business: 'Biznes' },
};

function euro(cents: number, language: EmailLanguage) {
  return new Intl.NumberFormat(language === 'sq' ? 'sq-AL' : 'en', {
    style: 'currency',
    currency: 'EUR',
  }).format(cents / 100);
}

function activationActions({ web, app }: ActivationLinks, language: EmailLanguage): Link[] {
  const browser = {
    label: language === 'sq' ? 'Aktivizoni në shfletues' : 'Activate in browser',
    href: web,
  };
  return app
    ? [{ label: language === 'sq' ? 'Hapni në aplikacion' : 'Open in the app', href: app }, browser]
    : [browser];
}

export const templates: Record<EmailLanguage, Templates> = {
  en: {
    verification: (link, code) => ({
      subject: 'Verify your email address',
      text: code
        ? 'Enter this verification code to confirm your email address.\n\n' + code
        : 'Confirm your email address to continue your registration.',
      links: [{ label: 'Verify your email', href: link }],
    }),
    approval: (links, activate) => ({
      subject: 'Your registration was approved',
      text: activate
        ? 'Your registration request was approved. Activate your account and choose a password to sign in.'
        : 'Your registration request was approved. Once your account is activated, you can sign in here.',
      links: activate ? activationActions(links, 'en') : [{ label: 'Sign in', href: links.web }],
    }),
    rejection: (reason) => ({
      subject: 'Your registration was declined',
      text:
        'Your registration request was declined.' +
        (reason ? '\n\nReason for the decision\n' + reason : ''),
    }),
    invitation: (links) => ({
      subject: 'Activate your account',
      text: 'You have been invited to create a password and activate your account.',
      links: activationActions(links, 'en'),
    }),
    passwordReset: (code, link) => ({
      subject: 'Your password reset code',
      text:
        'Use this code to reset your password.\n\n' +
        code +
        '\n\nIf you did not request a password reset, you can ignore this email.',
      links: [{ label: 'Reset your password', href: link }],
    }),
    registrationSubmitted: (email, type, id, link) => ({
      subject: 'New registration submitted',
      text: `A customer submitted a registration.\n\nApplicant: ${email}\nClient type: ${clientTypes.en[type]}\nRegistration: ${id}`,
      links: [{ label: 'View registrations', href: link }],
    }),
    clientActivated: (name, email, id, link) => ({
      subject: 'Client account activated',
      text: `${name} activated their client administrator account.\n\nEmail: ${email}\nClient: ${id}`,
      links: [{ label: 'View client', href: link }],
    }),
    paymentReceipt: (cents, invoiceId, receiptId) => ({
      subject: 'Your payment receipt',
      text: `We received your payment.\n\nAmount paid: ${euro(cents, 'en')}\nInvoice: ${invoiceId}\nReceipt: ${receiptId}`,
    }),
    paymentFailed: (reason, invoiceId, link) => ({
      subject: reason === 'cancelled' ? 'Your checkout was cancelled' : 'Your payment was declined',
      text:
        (reason === 'cancelled' ? 'Your checkout was cancelled.' : 'Your payment was declined.') +
        ' You can return to checkout and try again. If your session has expired, request a new verification code using the link below.' +
        '\n\nInvoice: ' +
        invoiceId,
      links: [{ label: 'Open email verification', href: link }],
    }),
  },
  sq: {
    verification: (link, code) => ({
      subject: 'Verifikoni adresën tuaj të emailit',
      text: code
        ? 'Shkruani këtë kod verifikimi për të konfirmuar adresën tuaj të emailit.\n\n' + code
        : 'Konfirmoni adresën tuaj të emailit për të vazhduar regjistrimin.',
      links: [{ label: 'Verifikoni emailin', href: link }],
    }),
    approval: (links, activate) => ({
      subject: 'Regjistrimi juaj është miratuar',
      text: activate
        ? 'Kërkesa juaj për regjistrim është miratuar. Aktivizoni llogarinë dhe caktoni një fjalëkalim për të hyrë.'
        : 'Kërkesa juaj për regjistrim është miratuar. Pasi të aktivizoni llogarinë, mund të hyni këtu.',
      links: activate
        ? activationActions(links, 'sq')
        : [{ label: 'Hyni në llogari', href: links.web }],
    }),
    rejection: (reason) => ({
      subject: 'Regjistrimi juaj është refuzuar',
      text:
        'Kërkesa juaj për regjistrim është refuzuar.' +
        (reason ? '\n\nArsyeja e vendimit\n' + reason : ''),
    }),
    invitation: (links) => ({
      subject: 'Aktivizoni llogarinë tuaj',
      text: 'Jeni ftuar të krijoni një fjalëkalim dhe të aktivizoni llogarinë tuaj.',
      links: activationActions(links, 'sq'),
    }),
    passwordReset: (code, link) => ({
      subject: 'Kodi për rivendosjen e fjalëkalimit',
      text:
        'Përdorni këtë kod për të rivendosur fjalëkalimin.\n\n' +
        code +
        '\n\nNëse nuk e keni kërkuar rivendosjen e fjalëkalimit, mund ta shpërfillni këtë email.',
      links: [{ label: 'Rivendosni fjalëkalimin', href: link }],
    }),
    registrationSubmitted: (email, type, id, link) => ({
      subject: 'Kërkesë e re për regjistrim',
      text: `Një klient ka dërguar një kërkesë për regjistrim.\n\nAplikanti: ${email}\nLloji i klientit: ${clientTypes.sq[type]}\nRegjistrimi: ${id}`,
      links: [{ label: 'Shikoni regjistrimet', href: link }],
    }),
    clientActivated: (name, email, id, link) => ({
      subject: 'Llogaria e klientit u aktivizua',
      text: `${name} aktivizoi llogarinë e administratorit të klientit.\n\nEmaili: ${email}\nKlienti: ${id}`,
      links: [{ label: 'Shikoni klientin', href: link }],
    }),
    paymentReceipt: (cents, invoiceId, receiptId) => ({
      subject: 'Dëshmia e pagesës suaj',
      text: `Pagesa juaj është pranuar.\n\nShuma e paguar: ${euro(cents, 'sq')}\nFatura: ${invoiceId}\nDëshmia e pagesës: ${receiptId}`,
    }),
    paymentFailed: (reason, invoiceId, link) => ({
      subject: reason === 'cancelled' ? 'Pagesa u anulua' : 'Pagesa juaj u refuzua',
      text:
        (reason === 'cancelled' ? 'Pagesa u anulua.' : 'Pagesa juaj u refuzua.') +
        ' Kthehuni te faqja e pagesës dhe provoni përsëri. Nëse sesioni ka skaduar, kërkoni një kod të ri verifikimi përmes lidhjes më poshtë.' +
        '\n\nFatura: ' +
        invoiceId,
      links: [{ label: 'Hapni verifikimin e emailit', href: link }],
    }),
  },
};

const entities: Record<string, string> = {
  '&': '&amp;',
  '<': '&lt;',
  '>': '&gt;',
  '"': '&quot;',
  "'": '&#39;',
};

function escapeHtml(value: string) {
  return value.replace(/[&<>"']/g, (character) => entities[character]);
}

export function renderEmail(email: EmailContent, language: EmailLanguage, logoId: string) {
  const links = email.links ?? [];
  return {
    subject: email.subject,
    text: [email.text, ...links.map(({ label, href }) => label + '\n' + href)].join('\n\n'),
    html: `<!doctype html><html lang="${language}"><body style="margin:0;padding:24px;background:#e9e5d9;color:#384238;font:16px/1.5 Arial,sans-serif">
      <main style="max-width:560px;margin:auto;padding:24px;background:#fff">
        <img src="cid:${logoId}" width="300" height="60" alt="DomusCare" style="max-width:100%;height:auto">
        <h1 style="font:normal 25px/1.25 Georgia,serif">${escapeHtml(email.subject)}</h1>
        ${email.text
          .split('\n\n')
          .map((line) => '<p>' + escapeHtml(line).replace(/\n/g, '<br>') + '</p>')
          .join('')}
        ${links.map(({ label, href }) => `<p><a href="${escapeHtml(href)}" style="color:#72633f">${escapeHtml(label)}</a></p>`).join('')}
      </main>
    </body></html>`,
  };
}
