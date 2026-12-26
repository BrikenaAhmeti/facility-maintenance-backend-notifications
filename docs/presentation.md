# Notifications

RabbitMQ carries versioned events. Notifications routes email and inbox entries to the
current recipients, and deduplicates delivery by event, recipient and channel.

---

# Delivery evidence

The integrated smoke saw a verification email in Mailpit. The HTTP contract suite checked
an assignment arriving in the technician's inbox and being marked read.

---

# Recovery and privacy

Redis carries replica-to-replica updates. The socket requires current membership.
Platform administrators can inspect redacted failures and retry a delivery.
See the [demo](demo.md), [events](events.md) and [socket contract](socket.md).

Commit `5bc199b` by `BrikenaAhmeti` records the failed-delivery recovery work.
