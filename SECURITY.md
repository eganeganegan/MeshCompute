# Security policy

## Current behavior

The initial worker runs locally, reads OS resource information, and writes a JSON record to stdout. It accepts a fixed set of CLI commands. Treat inspection output as host metadata when collecting it across organizations.

## Reporting a vulnerability

Use the hosting repository's private vulnerability reporting feature when available. Otherwise contact a maintainer privately before opening a public issue. Include the affected version, platform, impact, and the smallest safe reproduction. Omit credentials and other sensitive data.

## Networked milestones

Controller endpoints will require authenticated identities and role-based authorization. Worker enrollment, credential rotation, and encrypted transport are prerequisites for deployments across machines. The project will document the trust model, data flow, and backend-specific execution boundaries before shipping remote execution.
