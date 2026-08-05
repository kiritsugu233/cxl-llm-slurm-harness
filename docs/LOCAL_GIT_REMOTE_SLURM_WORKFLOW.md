# Local Git → existing Slurm allocation workflow

## Control boundary

The Codex control plane and all source editing remain on the user's local Mac.
No Codex binary, model, daemon, IDE server, credential, or persistent agent is
installed or executed on the cluster.

```text
local reviewable patch
    → local tests
    → local commit and GitHub push
    → bounded SSH to the login node
    → remote fetch + merge --ff-only
    → validate a user-owned RUNNING allocation
    → srun --jobid=<id> into the allocated node
    → execute one fixed action
    → stream stdout/stderr into a local audit log
    → copy explicitly allowlisted result files back to local storage
```

The user creates and releases every allocation. The harness does not implement
`salloc`, `sbatch`, `scancel`, renewal, resubmission, or direct compute-node SSH.

## Why remote synchronization uses fetch + fast-forward

The user-facing description may call this step `git pull`, but the harness uses
the auditable equivalent:

```bash
git fetch --no-tags <credential-free-url> <expected-branch>
git merge --ff-only FETCH_HEAD
```

It first requires:

- a clean local worktree;
- a clean remote worktree;
- the configured branch on both sides;
- successful local GitHub push;
- an exact local/remote HEAD match after synchronization.

It refuses merge commits, rebases, force updates, resets, cleaning, and remote
GitHub pushes. The lightweight fetch/fast-forward happens on the login node;
builds and tests happen only through `srun` in the allocation.

## Activation stages

### 1. Create a site-local configuration

Copy the public example to an ignored local file and fill in the site-specific
identity, paths, and scheduler values:

```bash
cp configs/cluster.example.json configs/cluster.local.json
```

Keep `activation` set to `readonly-probe`. This permits only:

```bash
python3 scripts/cluster_harness.py check-ssh
python3 scripts/cluster_harness.py discover-x86
python3 scripts/cluster_harness.py list-actions
```

All repository and compute operations fail locally in this mode.

### 2. User allocation

After x86 discovery, the user manually starts a small allocation and supplies
the job ID. A new active config must lock all of the following values:

- SSH identity;
- Slurm user;
- partition;
- exact node name;
- CPUs per task;
- local and remote repository paths;
- expected branches and fetch URLs.

The config must use `active-existing-allocation`. Do not activate an ambiguous
or wildcard node configuration.

### 3. Architecture-neutral attach probe

The first compute action is always:

```bash
python3 scripts/cluster_harness.py \
  --config configs/<locked-active-config>.json \
  run compute-probe \
  --job-id <JOB_ID>
```

The probe verifies the Slurm job context, expected partition, exact hostname,
CPU architecture, CPU topology, and Slurm environment. It does not inspect a
repository, use a GPU, download dependencies, or run project code. Its maximum
harness time is two minutes.

### 4. Local change and synchronization

Only after the attach probe passes:

1. Codex edits the local clone with reviewable patches.
2. Local tests run.
3. The local diff is reviewed and committed.
4. The commit is pushed from the local machine.
5. The harness fast-forwards the clean remote clone.
6. The harness verifies identical Git SHAs before each project action.

No uncommitted local file is copied directly to the cluster.

## Execution and log return

`run` invokes only an action in the source-code allowlist. It streams combined
stdout/stderr to the caller and simultaneously writes a local log under:

```text
artifacts/cluster-harness/<timestamp>-<action>-j<job-id>.log
```

This means the primary execution log is already local even if the SSH session
later fails. The corresponding JSON audit record contains the job identity,
node, Git revisions, command, timestamps, exit code, timeout, and local log
path.

For an additional remote result, use an exact file path:

```bash
python3 scripts/cluster_harness.py \
  --config configs/<locked-active-config>.json \
  collect \
  --repo cxl \
  --path runs/<run-id>/<case>/metrics.json
```

Collection safeguards:

- one regular file per call;
- no directory recursion;
- no absolute path or `..`;
- no spaces or shell metacharacters;
- no symbolic link;
- resolved path must stay inside the configured remote repository;
- only documented result/log prefixes and suffixes;
- maximum size 2 GiB;
- no overwrite of a local artifact;
- local SHA-256 recorded after transfer;
- SSH agent, X11, local commands, multiplexing, and all forwarding disabled.

## Stop conditions

The workflow stops without repair or fallback when:

- non-interactive SSH authentication fails;
- job ownership, state, partition, or node does not match;
- zero or multiple allocations match and no explicit job ID is supplied;
- insufficient allocation time remains;
- a local or remote worktree is dirty;
- branches or Git revisions differ;
- the remote update is not fast-forwardable;
- an action is not allowlisted;
- a timeout is reached;
- a requested result path fails collection validation;
- the cluster policy interpretation remains unresolved for active project work.
