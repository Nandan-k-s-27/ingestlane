# Security

## Reporting a vulnerability

Please do not open a public issue. Use **Report a vulnerability** on the
[Security tab](https://github.com/Nandan-k-s-27/ingestlane/security) of the repository. Say which version you use and
how to reproduce the problem, without real secrets or records. This is a personal project: expect an answer within two
weeks, not within hours.

## Supported versions

Only the newest release gets fixes.

## What is in scope

For example: a secret that reaches a log, an error message, a checkpoint or another host; a source response that makes
the library write outside its destination; SQL built from data.

A pipeline definition is trusted input. It names tables, addresses, storage paths and environment variables, so whoever
can edit it can read what the process can read. Connectors from other packages are code that runs with the same rights.

[docs/design.md](docs/design.md#secrets) describes how secrets are handled.
