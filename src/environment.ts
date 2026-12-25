export const apiPrefix = 'api/v1';

export function parsePort(value = '3003') {
  const port = Number(value);

  if (!/^\d+$/.test(value) || port < 1 || port > 65535) {
    throw new Error('PORT must be an integer between 1 and 65535');
  }

  return port;
}
