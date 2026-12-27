# Security policy

Use **Security → Report a vulnerability** on the repository when private reporting is available. Otherwise contact the maintainer through an existing private channel or ask for a private contact in an issue. Keep the finding and its reproduction out of public discussions.

Include the affected revision, expected behavior and a minimal example using the [synthetic fixtures](fixtures). For a delivery issue, identify the storage backend and whether the receiver used replication. Exclude private records, keys, credentials, certificates, queues, databases and raw logs.

Security fixes target the current `main` branch. Please report authorization failures, acceptance of contradictory records, reuse of a receipt for a changed submission and acknowledgments issued without the configured storage guarantees.

Keep the [gateway](gateway/README.md) on a private network. Protect both the original evidence and the local index. A keyed identifier can still reveal repeated use. Restrict backups and logs to the same trust domain. The [replication drill](gateway/recovery.md) assumes an operator who controls the test host.
