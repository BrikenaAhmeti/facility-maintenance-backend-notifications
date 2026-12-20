import type { EmailLanguage } from '../email/email-events';
import type { Notice } from './notification-inbox';

const en = {
  offer: ['Maintenance offer', 'A work order is available for the team.'],
  reported: ['Work order reported', 'A new work order was reported.'],
  assigned: ['Work order assigned', 'A technician has been assigned to the work order.'],
  acknowledged: ['Work order acknowledged', 'The technician has acknowledged the work order.'],
  enRoute: [
    'Technician on the way',
    'The technician is on the way. Open the work order to see the estimated arrival.',
  ],
  inProgress: ['Repair in progress', 'The technician has started work.'],
  waitingParts: ['Waiting for parts', 'The repair is waiting for parts.'],
  done: ['Repair completed', 'The technician has marked the repair complete.'],
  confirmed: ['Repair confirmed', 'The completed repair has been confirmed.'],
  cancelled: ['Work order cancelled', 'The work order has been cancelled.'],
  returned: ['Work order reopened', 'The repair was returned for further work.'],
  message: ['New work order message', 'You have a new message in the work order thread.'],
  coverage: ['Maintenance coverage needed', 'A work order needs a technician on duty.'],
  urgent: ['Urgent offer unanswered', 'An urgent work order needs an assignment.'],
  application: [
    'Application received',
    'We have received your application and will let you know when it has been reviewed.',
  ],
  applicationStaff: ['New client application', 'A client application is ready for review.'],
  paymentFailure: ['Checkout payment failed', 'The checkout payment was declined or cancelled.'],
  renewalFailure: ['Subscription renewal failed', 'The renewal payment is outstanding.'],
  renewalWarning: [
    'Subscription suspension warning',
    'The renewal is still unpaid on day nine. Access will be suspended on day ten unless payment is received.',
  ],
  suspended: [
    'Subscription access suspended',
    'Access was suspended because the renewal payment is outstanding.',
  ],
  restored: [
    'Subscription access restored',
    'The recovery payment was received and access has been restored.',
  ],
  manualHold: [
    'Recovery payment received',
    'The payment was received. The organization remains on a manual hold.',
  ],
  recovery: [
    'Recover subscription access',
    'Use the verification link to continue recovering your subscription.',
  ],
  recoveryStaff: [
    'Subscription recovery requested',
    'The subscription owner has requested a recovery link.',
  ],
} as const;

export type NoticeKind = keyof typeof en;

const sq = {
  offer: ['Ofertë mirëmbajtjeje', 'Një urdhër pune është në dispozicion të ekipit.'],
  reported: ['U raportua një urdhër pune', 'Është raportuar një urdhër i ri pune.'],
  assigned: ['U caktua një teknik', 'Një teknik është caktuar për urdhrin e punës.'],
  acknowledged: ['U pranua urdhri i punës', 'Tekniku e ka pranuar urdhrin e punës.'],
  enRoute: [
    'Tekniku është rrugës',
    'Tekniku është rrugës. Hapni urdhrin e punës për të parë kohën e parashikuar të mbërritjes.',
  ],
  inProgress: ['Riparimi është në proces', 'Tekniku e ka filluar punën.'],
  waitingParts: ['Në pritje të pjesëve', 'Riparimi po pret pjesët e nevojshme.'],
  done: ['Riparimi përfundoi', 'Tekniku e ka shënuar riparimin si të përfunduar.'],
  confirmed: ['Riparimi u konfirmua', 'Riparimi i përfunduar është konfirmuar.'],
  cancelled: ['Urdhri i punës u anulua', 'Urdhri i punës është anuluar.'],
  returned: ['Urdhri i punës u rihap', 'Riparimi u kthye për punë të mëtejshme.'],
  message: [
    'Mesazh i ri për urdhrin e punës',
    'Keni një mesazh të ri në bisedën e urdhrit të punës.',
  ],
  coverage: [
    'Nevojitet mbulim i mirëmbajtjes',
    'Një urdhër pune ka nevojë për një teknik në turn.',
  ],
  urgent: [
    'Ofertë urgjente pa përgjigje',
    'Një urdhër urgjent pune duhet t’i caktohet një tekniku.',
  ],
  application: [
    'Aplikimi juaj u pranua',
    'E kemi marrë aplikimin tuaj dhe do t’ju njoftojmë pas shqyrtimit.',
  ],
  applicationStaff: ['Aplikim i ri për klient', 'Një aplikim i klientit është gati për shqyrtim.'],
  paymentFailure: ['Pagesa dështoi', 'Pagesa u refuzua ose u anulua.'],
  renewalFailure: ['Rinovimi i abonimit dështoi', 'Pagesa për rinovim është ende e papaguar.'],
  renewalWarning: [
    'Paralajmërim për pezullimin e abonimit',
    'Rinovimi mbetet i papaguar në ditën e nëntë. Pa pagesë, qasja do të pezullohet në ditën e dhjetë.',
  ],
  suspended: [
    'Qasja në abonim u pezullua',
    'Qasja u pezullua sepse pagesa për rinovim mbetet e papaguar.',
  ],
  restored: ['Qasja në abonim u rikthye', 'Pagesa e rikuperimit u pranua dhe qasja u rikthye.'],
  manualHold: [
    'U pranua pagesa e rikuperimit',
    'Pagesa u pranua. Organizata mbetet e pezulluar manualisht.',
  ],
  recovery: [
    'Rikuperoni qasjen në abonim',
    'Përdorni lidhjen e verifikimit për të vazhduar rikuperimin e abonimit.',
  ],
  recoveryStaff: [
    'U kërkua rikuperimi i abonimit',
    'Pronari i abonimit ka kërkuar një lidhje rikuperimi.',
  ],
} satisfies Record<NoticeKind, readonly [string, string]>;

const messages = { en, sq };

export function notificationText(language: EmailLanguage, kind: NoticeKind, href?: string): Notice {
  const [title, message] = messages[language][kind];
  return { title, message, href };
}
