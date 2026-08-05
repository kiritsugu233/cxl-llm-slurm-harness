# cxl-llm-slurm-harness

A fail-closed local control plane for developing CXL-aware LLM software against
an existing Slurm allocation.

The harness keeps the coding agent and source editing on the local workstation.
The cluster receives only bounded SSH status queries, clean Git fast-forwards,
and fixed `srun` actions inside an allocation created by the user.

> [!WARNING]
> This project is an experimental safety wrapper, not a remote security
> sandbox. Obtain approval from the cluster operator before allowing an
> off-cluster AI tool to initiate commands, and review the site policy before
> enabling anything beyond read-only discovery.

## Workflow

```text
local patch and tests
    → local commit and GitHub push
    → short SSH operation on the login node
    → remote fetch + merge --ff-only
    → verify a user-owned RUNNING allocation
    → srun --jobid=<id> on the exact configured node
    → execute one fixed action
    → stream stdout/stderr into a local audit log
    → collect explicitly allowlisted result files
```

The harness does not implement allocation creation, renewal, resubmission, or
cancellation. It does not install an agent, daemon, IDE server, or credential on
the cluster.

## Safety properties

- `planning` and `readonly-probe` modes fail closed before project or compute
  work.
- SSH target, user, partition, node, CPU count, repository paths, branches, and
  fetch URLs are explicit configuration values.
- SSH requires non-interactive authentication and normal host-key verification.
- Agent forwarding, X11, local SSH commands, multiplexing, and all port
  forwarding are disabled.
- There is no CLI argument for an arbitrary remote shell command.
- The user creates the allocation; `salloc`, `sbatch`, `scancel`, and automatic
  resubmission are absent.
- Every compute action revalidates job owner, state, partition, node, CPU count,
  and remaining time.
- Local and remote repositories must be clean and at identical Git revisions
  before project actions run.
- Remote updates use only `git fetch` plus `git merge --ff-only`.
- Execution output is streamed into a timestamped local audit log.
- Additional artifact collection is restricted by repository, path, suffix,
  symlink checks, resolved location, and a 2 GiB per-file limit.

## Requirements

- Python 3.9 or newer
- OpenSSH client and `scp`
- Git
- A Slurm cluster reachable through a login node
- An approved non-interactive authentication method
- Two local/remote Git repositories described by the configuration

The current action set uses repository keys `cxl` and `ocean`, reflecting the
original CXL-aware LLM research workflow. Adapt the fixed action definitions in
`src/cluster_harness.py` only after reviewing their policy and resource impact.

## Setup

Create a private local configuration:

```bash
cp configs/cluster.example.json configs/cluster.local.json
chmod 600 configs/cluster.local.json
```

`configs/*.local.json` is ignored by Git. Do not commit real usernames,
hostnames, home directories, credentials, or internal repository URLs.

Start with:

```json
"activation": {
  "mode": "planning"
}
```

Run local checks:

```bash
python3 -m unittest discover -s tests -v
python3 scripts/cluster_harness.py list-actions
```

## Activation stages

### 1. Planning

No SSH or remote operation is allowed. This is the default example mode.

### 2. Read-only probe

After checking site policy, change the local configuration to:

```json
"activation": {
  "mode": "readonly-probe"
}
```

The only remote actions available are:

```bash
python3 scripts/cluster_harness.py check-ssh
python3 scripts/cluster_harness.py discover-x86
```

They run bounded identity and Slurm node-metadata queries on the login node.
They do not allocate resources, inspect repositories, or enter a compute node.

### 3. Existing allocation

The user manually creates an allocation and records its job ID. Lock the exact
partition, node, and CPU count in a separate local configuration, then set:

```json
"activation": {
  "mode": "active-existing-allocation"
}
```

Validate before project work:

```bash
python3 scripts/cluster_harness.py \
  --config configs/cluster.local.json \
  status --job-id JOB_ID

python3 scripts/cluster_harness.py \
  --config configs/cluster.local.json \
  run compute-probe --job-id JOB_ID
```

`compute-probe` is architecture-neutral, does not inspect a repository, and has
a two-minute harness limit.

## Synchronize committed code

The `sync` action performs this sequence:

1. require a clean local worktree and expected branch;
2. push the local branch from the workstation;
3. require a clean remote worktree and expected branch;
4. fetch the configured credential-free URL on the login node;
5. merge only with `--ff-only`;
6. verify the remote SHA equals the local SHA.

```bash
python3 scripts/cluster_harness.py \
  --config configs/cluster.local.json \
  sync --repo cxl
```

No uncommitted source file is copied directly to the cluster, and the remote
clone never pushes to GitHub.

## Run a fixed action

```bash
python3 scripts/cluster_harness.py \
  --config configs/cluster.local.json \
  run ocean-tests --job-id JOB_ID
```

The combined stdout/stderr stream is saved under
`artifacts/cluster-harness/`. The action record includes allocation identity,
Git revisions, timestamps, timeout, exit status, and log path.

## Collect an additional result

```bash
python3 scripts/cluster_harness.py \
  --config configs/cluster.local.json \
  collect --repo cxl \
  --path runs/RUN_ID/CASE_ID/metrics.json
```

Collection accepts one regular file per call. It does not recursively download
directories or follow symbolic links. A SHA-256 digest is recorded locally.

## Documentation

- [Detailed workflow](docs/LOCAL_GIT_REMOTE_SLURM_WORKFLOW.md)
- [Site policy checklist](SITE_POLICY_CHECKLIST.md)
- [Security policy](SECURITY.md)

## Limitations

- SSH authorization gives the remote account its normal user permissions; this
  harness cannot replace server-side isolation.
- Fixed actions still execute ordinary repository code. Review commits before
  running them.
- Scheduler configuration and site policy differ across clusters.
- The provided configuration is an example, not a safe production default for
  a specific site.
