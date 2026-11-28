# Security policy

## Current trust model

The controller requires separate operator and worker bearer tokens. The worker also presents a private identity key and a per-process session nonce. A worker token authorizes enrollment, and an operator token authorizes native command execution across the pool.

The controller defaults to loopback. Remote listeners require TLS, and clients must verify the controller using its CA and the hostname in its certificate. Restrict listener reachability and distribute the two tokens separately. Keep worker identity files private.

Jobs run with the worker account's permissions and can access its files and network. Run workers under dedicated accounts on machines intended for this use. The runtime applies process-group cleanup and an environment allowlist. Untrusted jobs require OS-level isolation outside MeshCompute.

## Reporting a vulnerability

Use the hosting repository's private vulnerability reporting feature when available. Otherwise contact a maintainer privately before opening a public issue. Include the affected version, platform, impact, and the smallest safe reproduction. Omit credentials and other sensitive data.

## Credential operation

To rotate a role token, restart the controller with the new token and update the corresponding clients or workers. Restarting the controller preserves SQLite state. Review whether any running commands can tolerate a worker lease ending during rotation.
