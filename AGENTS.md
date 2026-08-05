# Repository agent rules

## Activation boundary

- Treat `planning` as the default mode.
- Do not execute SSH, GitHub writes, Slurm, synchronization, compute, or
  collection unless the user explicitly authorizes the corresponding stage.
- The user creates and owns allocations. Never run `salloc`, `sbatch`,
  `scancel`, continuous resubmission, or automatic allocation renewal.
- Keep every coding agent, IDE server, daemon, and model off the cluster.

## Local source of truth

- Edit source only in local repositories using reviewable patches.
- Preserve user changes and inspect Git status before staging.
- Run local tests before publishing or synchronizing.
- Remote source revisions must originate from reviewed local commits.
- Never copy uncommitted source files to the cluster.
- Never push to GitHub from a cluster host.
- Remote clones may only fetch and merge `--ff-only` from configured URLs.
- Never use forced pushes, `git reset --hard`, `git clean`, or destructive
  synchronization such as `rsync --delete`.

## Remote safety

- Do not expose an unrestricted remote-command argument.
- Login-node work must be short and light: identity/status queries, clean Git
  fast-forward, and dispatch into an existing allocation.
- Build, test, profiling, and experiment processes must run through `srun` in
  the validated allocation.
- Do not use privileged commands, system package installation, service
  management, public listeners, SSH tunnels, or firewall/network changes.
- Do not terminate processes that were not started by the current action.
- Bound every remote action by a timeout and retry limit.
- Stop when allocation discovery is empty or ambiguous.
- Stop on job owner, state, partition, node, branch, revision, or time mismatch.

## Credentials and public data

- Never request, read, copy, log, or commit passwords, private keys,
  passphrases, tokens, credential-bearing URLs, or Kerberos secrets.
- Keep real cluster configuration in `configs/*.local.json`; these files are
  ignored by Git.
- Public examples must use synthetic users, hosts, nodes, paths, and repository
  URLs.
- Do not publish internal cluster policies, incident output, or account-specific
  diagnostics.

## Verification

- Run `python3 -m unittest discover -s tests -v` after changes.
- Run `python3 scripts/cluster_harness.py list-actions` to audit the fixed action
  set.
- Run a secret/personal-identifier scan before public commits.
- In a new environment, proceed in this order: local tests, `check-ssh`,
  `discover-x86`, user allocation, `status`, `compute-probe`, repository status,
  synchronization, then explicitly approved project actions.
