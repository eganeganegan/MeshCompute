# 0022. Exchange single-use invitations through a trusted file channel

Accepted for personal pools.

The managed controller requires a client certificate before its first RPC.
Opening a second enrollment listener or relaxing authentication adds a new
attack surface. Instead use authenticated private file exchange. Pin the
pool CA and DNS name in a ten-minute invitation, generate the worker token
and identity locally, and redeem their hashes under a controller-side file
lock. Consume the invitation before publishing the policy. A crash can burn
a ticket. The return file contains a client key and must stay private.
Bootstrap depends on authenticating the initial file transfer independently.
No new RPC, database schema, unattended SSH or service manager is required.
