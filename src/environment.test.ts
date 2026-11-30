import assert from 'node:assert/strict';
import { test } from 'node:test';
import { parsePort } from './environment';

test('uses the service default when PORT is unset', () => {
  assert.equal(parsePort(), 3003);
});

test('accepts a valid configured port', () => {
  assert.equal(parsePort('8080'), 8080);
});

test('rejects invalid ports', () => {
  for (const value of ['', '0', '65536', '3.5', '3e3', 'http']) {
    assert.throws(() => parsePort(value), /PORT must be an integer/);
  }
});
