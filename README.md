# Facility Maintenance Notifications

Notifications consumes account, billing and work-order events. It sends localized email,
stores user inbox entries and audit records in MongoDB, and publishes inbox updates over
WebSocket. Redis carries live updates across replicas.

## Local development

Use Node 26.13.1 and run `npm ci`. Copy `.env.example` to `.env` and set the local
MongoDB, Redis, RabbitMQ, SMTP and JWT public key values. The parent stack supplies the
matching event registry and Mailpit. Point `WEB_APP_URL` at the local web app for activation
links.

```sh
npm run build
npm run start
```

Health is at `http://localhost:3003/health`. Mailpit uses port 8025 for inspection in
the parent Compose stack. The service exposes user-scoped inbox and audit routes, and a
platform-admin failed-delivery view.

## Checks

```sh
npm run lint
npm run typecheck
npm test
npm run docs:openapi
```

Use `E2E_USE_SERVICES=true` with disposable MongoDB, Redis, RabbitMQ and Mailpit when
running `npm run test:e2e`. See [OpenAPI](docs/openapi.json), [event versions](docs/events.md),
[socket messages](docs/socket.md), and the [demo](docs/demo.md) and
[presentation notes](docs/presentation.md). System setup is in the
[parent repository](https://github.com/BrikenaAhmeti/facility-maintenance-backend).
