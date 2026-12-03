# Security Policy

## Reporting a vulnerability

Please do not open a public issue for a security problem.

Report it privately through GitHub: open the **Security** tab of this repository and choose **Report a vulnerability**. Include the affected version or commit, the steps to reproduce it, and the impact you expect.

You should get a first reply within a week. Once a fix is released, the advisory is published with credit to the reporter, unless they prefer otherwise.

## Supported versions

Only the latest release receives security fixes.

## Scope notes

- Rows routed to the dead letter queue (`clickhouse.dlq`) contain the raw row payload, which may include personal data. They expire after `clickhouse.dlq.retentionDays` (default 30 days).
- `clickhouse.tls.insecureSkipVerify` turns off certificate verification. Use it only for local testing.
