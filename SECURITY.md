# Security policy

## Supported versions

This generator and its generated Slurm adapter are early research prototypes.
Only the latest `main` revision is maintained.

## Reporting a vulnerability

Please use GitHub's private vulnerability reporting or security-advisory
feature for the repository. Do not open a public issue containing credentials,
private cluster addresses, user identifiers, internal policies, or exploit
details.

## Threat-model boundary

The generator turns explicit project commands into a reviewable, project-local
contract. The generated adapter reduces accidental scope by validating
configuration, restricting action names, disabling SSH forwarding, checking
Slurm allocation identity and Git revisions, and auditing results. It does not
sandbox the remote account, cryptographically sign generated manifests, infer
safe commands from arbitrary prose, or make unreviewed repository code safe to
execute. Cluster access controls, Slurm resource isolation, code review, and
site policy remain authoritative.
