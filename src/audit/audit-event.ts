import { Type } from 'class-transformer';
import {
  ArrayMaxSize,
  ArrayUnique,
  IsArray,
  IsIn,
  IsObject,
  IsUUID,
  Matches,
  MaxLength,
  ValidateIf,
  ValidateNested,
} from 'class-validator';

export const auditEventType = 'AuditRecorded';
export const auditEventVersion = 1;
export const auditIdentifier = /^(?:[a-f0-9]{24}|[a-f0-9]{64}|[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12})$/i;
export const auditCorrelationId = /^[a-z0-9][a-z0-9_-]{0,63}$/i;
const name = /^[a-z][a-z0-9_]*(?:[.-][a-z][a-z0-9_]*)*$/i;
const fieldName = /^[a-z][a-z0-9_]*(?:\.[a-z][a-z0-9_]*)*$/i;
const outcomes = ['succeeded', 'failed', 'denied', 'requested'] as const;

class AuditTarget {
  @Matches(name)
  @MaxLength(64)
  type!: string;

  @Matches(auditIdentifier)
  id!: string;
}

export class AuditRecorded {
  @ValidateIf((_: unknown, value: unknown) => value !== 'system')
  @IsUUID()
  actor!: string;

  @ValidateIf((_: unknown, value: unknown) => value !== null)
  @IsUUID()
  clientId!: string | null;

  @Matches(name)
  @MaxLength(64)
  action!: string;

  @IsObject()
  @ValidateNested()
  @Type(() => AuditTarget)
  target!: AuditTarget;

  @IsIn(outcomes)
  outcome!: (typeof outcomes)[number];

  @Matches(auditCorrelationId)
  correlationId!: string;

  @IsArray()
  @ArrayMaxSize(32)
  @ArrayUnique()
  @Matches(fieldName, { each: true })
  @MaxLength(64, { each: true })
  changedFields!: string[];
}
