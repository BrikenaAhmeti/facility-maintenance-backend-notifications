import {
  IsEmail,
  IsIn,
  IsISO8601,
  IsOptional,
  IsString,
  IsUUID,
  Length,
  Matches,
  MaxLength,
} from 'class-validator';

const emailLanguages = ['en', 'sq'] as const;
export type EmailLanguage = (typeof emailLanguages)[number];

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

export class RegistrationRejectedEvent extends EmailRecipient {
  @IsOptional()
  @IsString()
  @MaxLength(1000)
  reason?: string;
}

export class PasswordResetEvent extends EmailRecipient {
  @IsUUID()
  userId!: string;

  @IsString()
  @Matches(/^[0-9]{6}$/)
  code!: string;

  @IsISO8601({ strict: true, strictSeparator: true })
  expiresAt!: string;
}
