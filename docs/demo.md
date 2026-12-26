# Notifications demo

Use the disposable parent stack. Trigger registration and show the verification email in
Mailpit with the code hidden. Watch the assigned technician's inbox while a client admin
assigns a ticket. Show the unread count and mark the entry read. The inbox stores entries
in `notification_inbox` and refreshes by REST after a socket reconnect.

Inspect queue consumer counts and the redacted delivery status. The parent repository
records a fixture retry that delivered twice and processed once. A permanent failure
and the platform-only retry route belong in the isolated Notifications tests.

Use the [REST contract](openapi.json), [events](events.md), [socket](socket.md) and
[presentation notes](presentation.md). Keep message bodies, login credentials and
activation links outside screenshots.
