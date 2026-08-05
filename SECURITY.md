# Security policy

## Supported versions

This project is an early research prototype. Only the latest `main` revision is
maintained.

## Reporting a vulnerability

Please use GitHub's private vulnerability reporting or security-advisory
feature for the repository. Do not open a public issue containing credentials,
private cluster addresses, user identifiers, internal policies, or exploit
details.

## Threat-model boundary

The harness reduces accidental scope by validating configuration, restricting
actions, disabling SSH forwarding, checking Slurm allocation identity, and
auditing results. It does not sandbox the remote account or make unreviewed
repository code safe to execute. Cluster access controls, Slurm resource
isolation, code review, and site policy remain authoritative.
