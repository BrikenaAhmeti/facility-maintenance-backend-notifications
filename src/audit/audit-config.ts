import { Injectable } from '@nestjs/common';

const dayMs = 86_400_000;

function readDays(name: string, fallback: number) {
  const value = process.env[name]?.trim() || String(fallback);
  const days = Number(value);
  if (!/^\d+$/.test(value) || days < 1 || days > 36_500) {
    throw new Error(name + ' must be an integer between 1 and 36500');
  }
  return days * dayMs;
}

@Injectable()
export class AuditConfig {
  readonly archiveAfterMs = readDays('AUDIT_ARCHIVE_AFTER_DAYS', 60);
  readonly retentionMs = readDays('AUDIT_RETENTION_DAYS', 90);
  readonly archiveRetentionMs = readDays('AUDIT_ARCHIVE_RETENTION_DAYS', 365);

  constructor() {
    if (this.archiveAfterMs >= this.retentionMs) {
      throw new Error('AUDIT_ARCHIVE_AFTER_DAYS must be less than AUDIT_RETENTION_DAYS');
    }
  }
}
