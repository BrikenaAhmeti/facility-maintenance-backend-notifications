import { Injectable } from '@nestjs/common';
import { isEmail, isFQDN, isIP } from 'class-validator';

function required(name: string) {
  const value = process.env[name]?.trim();
  if (!value) throw new Error(name + ' is required');
  return value;
}

function readSmtpHost() {
  const host = required('SMTP_HOST');
  if (!isIP(host) && !isFQDN(host, { require_tld: false })) {
    throw new Error('SMTP_HOST must be a hostname or IP address');
  }
  return host;
}

function readSmtpPort() {
  const value = required('SMTP_PORT');
  const port = Number(value);
  if (!/^\d+$/.test(value) || port < 1 || port > 65535) {
    throw new Error('SMTP_PORT must be an integer between 1 and 65535');
  }
  return port;
}

function readSmtpFrom() {
  const address = required('SMTP_FROM');
  if (!isEmail(address)) throw new Error('SMTP_FROM must be an email address');
  return address;
}

function readIntakeAddress() {
  const address = process.env.PLATFORM_INTAKE_EMAIL?.trim();
  if (address && !isEmail(address)) {
    throw new Error('PLATFORM_INTAKE_EMAIL must be an email address');
  }
  return address || undefined;
}

function readWebAppUrl() {
  const url = URL.parse(required('WEB_APP_URL'));
  if (
    !url?.hostname ||
    !['http:', 'https:'].includes(url.protocol) ||
    url.username ||
    url.password ||
    url.search ||
    url.hash
  ) {
    throw new Error('WEB_APP_URL must be an HTTP or HTTPS base URL');
  }
  url.pathname = url.pathname.replace(/\/+$/, '') + '/';
  return url.href;
}

@Injectable()
export class EmailConfig {
  readonly host = readSmtpHost();
  readonly port = readSmtpPort();
  readonly from = readSmtpFrom();
  readonly webAppUrl = readWebAppUrl();
  readonly intakeAddress = readIntakeAddress();
  readonly testInvitations =
    process.env.NODE_ENV === 'development' || process.env.NODE_ENV === 'test';
}
