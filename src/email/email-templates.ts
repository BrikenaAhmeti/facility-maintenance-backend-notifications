import type { EmailLanguage } from './email-events';

export type EmailContent = { subject: string; text: string; expiresAt?: string };

type Templates = {
  verification(link: string, code?: string): EmailContent;
  approval(link: string, activate?: boolean): EmailContent;
  rejection(reason?: string): EmailContent;
  invitation(link: string): EmailContent;
  passwordReset(code: string, link: string): EmailContent;
};

export const templates: Record<EmailLanguage, Templates> = {
  en: {
    verification: (link, code) => ({
      subject: 'Verify your email address',
      text: code
        ? 'Enter this verification code to confirm your email address.\n\n' + code + '\n\n' + link
        : 'Confirm your email address to continue your registration.\n\n' + link,
    }),
    approval: (link, activate) => ({
      subject: 'Your registration was approved',
      text:
        (activate
          ? 'Your registration request was approved. Activate your account and choose a password to sign in.'
          : 'Your registration request was approved. Once your account is activated, you can sign in here.') +
        '\n\n' +
        link,
    }),
    rejection: (reason) => ({
      subject: 'Your registration was declined',
      text:
        'Your registration request was declined.' +
        (reason ? '\n\nReason for the decision\n' + reason : ''),
    }),
    invitation: (link) => ({
      subject: 'Activate your account',
      text: 'You have been invited to create a password and activate your account.\n\n' + link,
    }),
    passwordReset: (code, link) => ({
      subject: 'Your password reset code',
      text:
        'Use this code to reset your password.\n\n' +
        code +
        '\n\n' +
        link +
        '\n\nIf you did not request a password reset, you can ignore this email.',
    }),
  },
  sq: {
    verification: (link, code) => ({
      subject: 'Verifikoni adresën tuaj të emailit',
      text: code
        ? 'Shkruani këtë kod verifikimi për të konfirmuar adresën tuaj të emailit.\n\n' +
          code +
          '\n\n' +
          link
        : 'Konfirmoni adresën tuaj të emailit për të vazhduar regjistrimin.\n\n' + link,
    }),
    approval: (link, activate) => ({
      subject: 'Regjistrimi juaj është miratuar',
      text:
        (activate
          ? 'Kërkesa juaj për regjistrim është miratuar. Aktivizoni llogarinë dhe caktoni një fjalëkalim për të hyrë.'
          : 'Kërkesa juaj për regjistrim është miratuar. Pasi të aktivizoni llogarinë, mund të hyni këtu.') +
        '\n\n' +
        link,
    }),
    rejection: (reason) => ({
      subject: 'Regjistrimi juaj është refuzuar',
      text:
        'Kërkesa juaj për regjistrim është refuzuar.' +
        (reason ? '\n\nArsyeja e vendimit\n' + reason : ''),
    }),
    invitation: (link) => ({
      subject: 'Aktivizoni llogarinë tuaj',
      text: 'Jeni ftuar të krijoni një fjalëkalim dhe të aktivizoni llogarinë tuaj.\n\n' + link,
    }),
    passwordReset: (code, link) => ({
      subject: 'Kodi për rivendosjen e fjalëkalimit',
      text:
        'Përdorni këtë kod për të rivendosur fjalëkalimin.\n\n' +
        code +
        '\n\n' +
        link +
        '\n\nNëse nuk e keni kërkuar rivendosjen e fjalëkalimit, mund ta shpërfillni këtë email.',
    }),
  },
};
