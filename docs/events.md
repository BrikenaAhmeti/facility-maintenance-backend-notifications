# Notifications event versions

Notifications consumes the durable `events.notification` queue on the RabbitMQ `events`
topic exchange. The routing key is the event type. The envelope contains
`eventId`, `type`, `version`, `producer`, `occurredAt` and `data`.

| Producer                                       | Version | Event types                                                                                                                                                                                                                                                              |
| ---------------------------------------------- | ------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Identity                                       | 1, 2    | `EmailVerificationRequested`, `RegistrationApproved`                                                                                                                                                                                                                     |
| Identity                                       | 1       | `RegistrationSubmitted`, `RegistrationRejected`, `UserInvited`, `UserActivated`, `UserUpdated`, `UserDeactivated`, `PasswordResetRequested`, `PaymentSucceeded`, `PaymentFailed`                                                                                         |
| Identity                                       | 1       | `ClientAccessSnapshot`, `PlatformTeamMemberSnapshot`, `ClientTeamSnapshot`                                                                                                                                                                                               |
| Identity                                       | 1       | `SubscriptionRenewalWarning`, `SubscriptionAccessSuspended`, `SubscriptionAccessRestored`, `SubscriptionRecoveryRequested`                                                                                                                                               |
| Identity                                       | 2       | `SubscriptionRenewalFailed`                                                                                                                                                                                                                                              |
| Maintenance                                    | 1       | `WorkOrderOffered`, `WorkOrderCreated`, `WorkOrderAssigned`, `WorkOrderAcknowledged`, `WorkOrderStatusChanged`, `WorkOrderConfirmed`, `WorkOrderCancelled`, `WorkOrderReopened`, `WorkOrderCoverageEscalated`, `WorkOrderUrgentOfferEscalated`, `WorkOrderMessagePosted` |
| Identity, Maintenance, Property, Notifications | 1       | `AuditRecorded`                                                                                                                                                                                                                                                          |

Replay Identity events after upgrading, with Notifications consuming events, to populate
existing client and staff membership. Notifications checks the highest applied access
revision. Affected users lose access when the new snapshot reaches this service.

## Dead letters

Platform admins can page through dead letters and request a retry using the
[HTTP API](openapi.json). Listings contain event metadata and retry state. They never
include the body, recipient, headers, codes, tokens or SMTP error text.

Notifications acknowledges `events.notification.dead-letter` after persisting the record.
Records expire after seven days. A registered event with a valid envelope up to 1 MiB
can be retried. The original envelope and event ID go directly to the Notifications
queue. Retries are audited when requested and when they succeed or fail.
Successful sends and inbox entries retain their delivery keys. Each retry has a fresh
budget for failed email deliveries. An uncertain SMTP outcome stops further sends
because the server may have accepted the email. A resolved record drops its stored body.

Run `npm run docs:openapi` locally to regenerate the HTTP reference from the Nest
controllers. The WebSocket protocol is described in [socket.md](socket.md).
