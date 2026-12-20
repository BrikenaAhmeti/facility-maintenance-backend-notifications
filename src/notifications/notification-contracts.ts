import { Type } from 'class-transformer';
import {
  Allow,
  IsArray,
  IsBoolean,
  IsDefined,
  IsIn,
  IsInt,
  IsISO8601,
  IsObject,
  IsOptional,
  IsString,
  IsUUID,
  Max,
  MaxLength,
  Min,
  ValidateNested,
} from 'class-validator';
import { EmailRecipient, TokenEmailEvent, userRoles, type UserRole } from '../email/email-events';

const dateOptions = { strict: true, strictSeparator: true };
const workOrderTeams = ['client', 'platform'] as const;

class TeamMember {
  @IsUUID()
  userId!: string;

  @IsIn(userRoles)
  role!: UserRole;

  @IsIn(['invited', 'active', 'deactivated'])
  status!: string;

  @IsBoolean()
  active!: boolean;

  @IsArray()
  @IsIn(['manage_maintenance'], { each: true })
  permissions!: string[];

  @Allow()
  unitIds?: unknown;

  @Allow()
  cityCodes?: unknown;

  @Allow()
  skills?: unknown;

  @Allow()
  allSkills?: unknown;
}

export class ClientTeamEvent {
  @IsUUID()
  orgId!: string;

  @IsInt()
  @Min(0)
  @Max(Number.MAX_SAFE_INTEGER)
  membershipRevision!: number;

  @IsIn(['self', 'managed'])
  mode!: 'self' | 'managed';

  @IsBoolean()
  active!: boolean;

  @IsArray()
  @ValidateNested({ each: true })
  @Type(() => TeamMember)
  members!: TeamMember[];

  @Allow()
  siteCities?: unknown;
}

class WorkOrderEvent {
  @IsUUID()
  workOrderId!: string;

  @IsUUID()
  clientId!: string;

  @IsString()
  @MaxLength(128)
  nodeId!: string;
}

class WorkOrderTargetEvent extends WorkOrderEvent {
  @IsUUID()
  reporterId!: string;

  @IsOptional()
  @IsUUID()
  previousAssigneeId?: string | null;

  @IsOptional()
  @IsISO8601(dateOptions)
  occurredAt?: string;
}

export class WorkOrderOfferEvent extends WorkOrderTargetEvent {
  @IsArray()
  @IsUUID(undefined, { each: true })
  recipientIds!: string[];
}

export class WorkOrderEscalationEvent extends WorkOrderTargetEvent {
  @IsIn(workOrderTeams)
  team!: (typeof workOrderTeams)[number];

  @IsString()
  @MaxLength(128)
  cityCode!: string;

  @IsIn(['uncovered_shift', 'service_hours_unavailable', 'urgent_offer_unanswered'])
  reason!: string;
}

export class WorkOrderChangeEvent extends WorkOrderTargetEvent {
  @IsIn(workOrderTeams)
  team!: (typeof workOrderTeams)[number];

  @IsIn([
    'reported',
    'assigned',
    'en_route',
    'in_progress',
    'waiting_parts',
    'done',
    'confirmed',
    'reopened',
    'cancelled',
  ])
  status!: string;

  @Allow()
  number?: unknown;

  @Allow()
  itemId?: unknown;

  @Allow()
  locationPath?: unknown;

  @Allow()
  category?: unknown;

  @Allow()
  title?: unknown;

  @Allow()
  description?: unknown;

  @Allow()
  priority?: unknown;

  @Allow()
  assigneeId?: unknown;

  @Allow()
  dueAt?: unknown;

  @Allow()
  acknowledgedAt?: unknown;

  @Allow()
  source?: unknown;

  @Allow()
  createdAt?: unknown;

  @Allow()
  fromStatus?: unknown;

  @Allow()
  reason?: unknown;

  @Allow()
  etaMinMinutes?: unknown;

  @Allow()
  etaMaxMinutes?: unknown;
}

export class WorkOrderMessageEvent extends WorkOrderEvent {
  @IsUUID()
  messageId!: string;

  @IsUUID()
  authorId!: string;

  @IsArray()
  @IsUUID(undefined, { each: true })
  participantIds!: string[];
}

export class SubscriptionNoticeEvent {
  @IsUUID()
  orgId!: string;

  @IsUUID()
  subscriptionId!: string;

  @IsUUID()
  registrationRequestId!: string;

  @IsUUID()
  invoiceId!: string;

  @IsISO8601(dateOptions)
  dueAt!: string;

  @IsISO8601(dateOptions)
  graceEndsAt!: string;

  @IsDefined()
  @IsObject()
  @ValidateNested()
  @Type(() => EmailRecipient)
  payer!: EmailRecipient;

  @IsArray()
  @ValidateNested({ each: true })
  @Type(() => EmailRecipient)
  staff!: EmailRecipient[];
}

export class SubscriptionFailureEvent extends SubscriptionNoticeEvent {
  @IsUUID()
  organizationId!: string;

  @IsOptional()
  @IsUUID()
  paymentAttemptId!: string | null;

  @IsInt()
  @Min(0)
  amountCents!: number;

  @IsIn(['EUR'])
  currency!: string;

  @IsIn(['missed', 'declined', 'cancelled'])
  reason!: string;
}

export class SubscriptionRestoredEvent extends SubscriptionNoticeEvent {
  @IsBoolean()
  accessActive!: boolean;

  @IsBoolean()
  manualHold!: boolean;

  @IsISO8601(dateOptions)
  paidThrough!: string;
}

export class SubscriptionRecoveryEvent extends TokenEmailEvent {
  @IsUUID()
  orgId!: string;

  @IsUUID()
  subscriptionId!: string;

  @IsUUID()
  registrationRequestId!: string;

  @IsUUID()
  linkId!: string;

  @IsISO8601(dateOptions)
  expiresAt!: string;
}
