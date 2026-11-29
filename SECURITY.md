# Security

## Reporting vulnerabilities

Please report vulnerabilities privately rather than opening a public issue containing sensitive details. Use GitHub's private vulnerability reporting feature if available, or contact the repository maintainer to arrange a private report.

## Deployment

Keep configuration secrets and persistent crypto stores private. Restrict access to the deployment's `generated/` and `worker-state/` directories. Preserve both when upgrading or restoring the service.

Private-chat profile topics are optional and disabled by default. WhatsApp About text and known phone numbers published to `m.room.topic` are not end-to-end encrypted. Restrict access to the room, consider federation and historical state retention, and redact contact identifiers and profile content from shared logs. Uninstalling or disabling the feature does not erase previously published topics or their history. Keep migration account-data backups private.

See the [installation guide](deployment/mautrix-whatsapp-call/INSTALLATION.md) and [operations guide](deployment/mautrix-whatsapp-call/OPERATIONS.md) for configuration and credential management.
