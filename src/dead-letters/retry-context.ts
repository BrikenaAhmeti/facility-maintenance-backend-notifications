import { AsyncLocalStorage } from 'node:async_hooks';

export const retryContext = new AsyncLocalStorage<string>();
