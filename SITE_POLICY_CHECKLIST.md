# Site policy checklist

Do not activate remote execution until the cluster operator's rules answer the
questions below. This checklist is not a substitute for the site's policy.

## AI and automation

- May an AI coding tool running off-cluster initiate bounded SSH commands?
- Does a prohibition on “running agents on the cluster” also cover commands
  initiated by an off-cluster agent?
- May command output or source code be returned to an external AI service?

## Login and compute nodes

- Which commands are permitted on login nodes?
- Must compilation, tests, profiling, and experiments run inside Slurm jobs?
- Is direct compute-node SSH prohibited?
- May a separate login session attach to an existing allocation with
  `srun --jobid` and `--overlap`?

## Scheduler and resources

- What are the maximum wall time, CPU, memory, GPU, and cumulative usage limits?
- Are interactive allocations allowed for the intended workload?
- Are automatic resubmission, renewal, or long idle reservations prohibited?

## Network, data, and credentials

- Can login or compute nodes reach Git hosting and package registries?
- Are SSH forwarding, tunnels, listeners, or persistent services prohibited?
- Does the repository or its logs contain confidential, export-controlled,
  licensed, or personally identifiable data?
- What authentication mechanism is approved for non-interactive SSH and
  read-only Git fetch?

## Operational rule

When the policy is missing or ambiguous, remain in `planning` mode and ask the
site administrator. Do not reinterpret wording to bypass a restriction.
