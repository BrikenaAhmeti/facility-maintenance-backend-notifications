import {
  IsArray,
  IsBoolean,
  IsEmail,
  IsIn,
  IsInt,
  IsISO8601,
  IsOptional,
  IsString,
  IsUUID,
  Length,
  Matches,
  Max,
  MaxLength,
  Min,
} from 'class-validator';

const emailLanguages = ['en', 'sq'] as const;
const organizationTypes = ['private', 'building', 'business'] as const;
export const userRoles = [
  'platform_admin',
  'dispatcher',
  'our_technician',
  'client_admin',
  'client_user',
  'client_technician',
] as const;
export type EmailLanguage = (typeof emailLanguages)[number];
export type OrganizationType = (typeof organizationTypes)[number];
export type UserRole = (typeof userRoles)[number];

export class EmailRecipient {
  @IsEmail()
  @MaxLength(254)
  email!: string;

  @IsIn(emailLanguages)
  language!: EmailLanguage;
}

export class TokenEmailEvent extends EmailRecipient {
  @IsString()
  @Length(1, 256)
  token!: string;
}

export class UserInvitationEvent extends TokenEmailEvent {
  @IsOptional()
  @IsUUID()
  invitationId?: string;
}

export class RegistrationRejectedEvent extends EmailRecipient {
  @IsOptional()
  @IsString()
  @MaxLength(1000)
  reason?: string;
}

export class CodeEmailEvent extends EmailRecipient {
  @IsString()
  @Matches(/^[0-9]{6}$/)
  code!: string;

  @IsISO8601({ strict: true, strictSeparator: true })
  expiresAt!: string;
}

export class PasswordResetEvent extends CodeEmailEvent {
  @IsUUID()
  userId!: string;
}

export class RegistrationVerificationEvent extends CodeEmailEvent {
  @IsUUID()
  registrationRequestId!: string;

  @IsOptional()
  @IsUUID()
  verificationId?: string;
}

export class RegistrationSubmittedEvent extends EmailRecipient {
  @IsUUID()
  registrationRequestId!: string;

  @IsIn(organizationTypes)
  organizationType!: OrganizationType;
}

export class RegistrationApprovedEvent extends UserInvitationEvent {
  @IsUUID()
  registrationRequestId!: string;

  @IsUUID()
  organizationId!: string;

  @IsUUID()
  userId!: string;

  @IsISO8601({ strict: true, strictSeparator: true })
  expiresAt!: string;
}

export class UserStateEvent extends EmailRecipient {
  @IsUUID()
  userId!: string;

  @IsOptional()
  @IsUUID()
  orgId!: string | null;

  @IsString()
  @Length(1, 120)
  fullName!: string;

  @IsOptional()
  @IsString()
  @MaxLength(32)
  phone!: string | null;

  @IsIn(userRoles)
  role!: UserRole;

  @IsArray()
  @IsString({ each: true })
  skills!: string[];

  @IsArray()
  @IsString({ each: true })
  unitIds!: string[];

  @IsBoolean()
  active!: boolean;
}

class PaymentEvent {
  @IsUUID()
  registrationRequestId!: string;

  @IsUUID()
  invoiceId!: string;

  @IsUUID()
  paymentAttemptId!: string;

  @IsInt()
  @Min(0)
  @Max(2_147_483_647)
  amountCents!: number;

  @IsIn(['EUR'])
  currency!: 'EUR';
}

export class PaymentSucceededEvent extends PaymentEvent {
  @IsUUID()
  organizationId!: string;

  @IsUUID()
  receiptId!: string;
}

export class PaymentFailedEvent extends PaymentEvent {
  @IsIn(['declined', 'cancelled'])
  reason!: 'declined' | 'cancelled';
}
