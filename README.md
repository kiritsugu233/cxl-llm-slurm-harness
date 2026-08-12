# cxl-llm-slurm-harness

这是一个面向 Slurm 科研集群的、本地运行且默认拒绝危险操作（fail-closed）的实验控制器。它的目标是让代码修改和 AI 编程代理始终留在本地工作站，只通过受限 SSH 将已经审核并提交的代码同步到集群，然后在用户预先创建的 Slurm allocation 中执行固定动作，最后把日志和实验结果带回本地分析。

> [!WARNING]
> 本项目是实验性的安全包装层，不是远端安全沙箱。启用真实集群访问前，必须先确认站点是否允许集群外的自动化工具发起 SSH 命令，以及哪些操作可以在登录节点和计算节点执行。集群策略始终优先于本项目的默认规则。

![cxl-llm-slurm-harness 工作流](docs/workflow.svg)

## 它解决什么问题

常见的远程开发方式会把 Agent、IDE server 或长期运行的服务直接放到集群上，这可能违反集群规定，也会扩大凭据和远程命令的暴露范围。本项目采用不同的控制边界：

- Agent 只在本地读取和修改代码；
- 本地先运行测试、审查 diff、commit 并 push 到 GitHub；
- SSH 端点、用户、分区、节点、CPU 数量和仓库路径全部写死在本地配置中；
- 登录节点只执行短时身份检查、Slurm 元数据查询和 Git fast-forward；
- 计算任务只能通过 `srun --jobid=<已有作业>` 进入指定 allocation；
- 只能运行源码中定义的固定 action，不接受任意远端 shell 参数；
- stdout/stderr 实时写入本地审计日志，额外文件按白名单逐个取回。

Harness 不会创建、续期或取消 allocation，也不实现 `salloc`、`sbatch`、`scancel`、自动重投或直接 SSH 到计算节点。

## 工作流

一次完整执行按以下顺序进行：

1. 在本地用可审查的 patch 修改代码并运行测试。
2. 本地 commit，并从本地工作站 push 到 GitHub。
3. Harness 通过受限 SSH 连接登录节点。
4. 远端仓库必须是干净工作树，并使用 `git fetch` 与 `git merge --ff-only` 同步。
5. Harness 核验作业所有者、状态、分区、节点、CPU 数量和剩余时间。
6. 通过 `srun --jobid` 在精确匹配的 allocation 内运行一个固定 action。
7. 输出实时保存到本地 `artifacts/cluster-harness/`。
8. 如需额外结果，使用 `collect` 取回单个白名单文件并记录 SHA-256。

## 安全边界

- `planning` 和 `readonly-probe` 模式会在执行项目代码或计算任务之前拒绝操作。
- SSH 必须使用非交互认证和正常的 host key 校验。
- Agent forwarding、X11、本地 SSH command、连接复用和所有端口转发均被禁用。
- 配置解析器拒绝未列入白名单的 SSH option。
- 每次计算 action 都会重新验证 allocation，不复用旧的验证结论。
- 项目 action 开始前，本地与远端仓库必须干净、分支一致且 commit SHA 完全相同。
- 不使用 force push、rebase、`git reset --hard`、`git clean` 或远端 GitHub push。
- 结果收集限制仓库、相对路径、后缀、符号链接、解析后位置和单文件大小（最大 2 GiB）。
- 所有远端操作都有超时；匹配为空、匹配不唯一或身份不一致时立即停止。

固定 action 当前使用 `cxl` 和 `ocean` 两个仓库键，对应最初的 CXL-aware LLM 实验。修改 `src/cluster_harness.py` 中的 action 定义前，应重新评估命令的策略合规性与资源影响。

## 环境要求

基本功能需要：

- Python 3.9 或更高版本；
- OpenSSH 客户端与 `scp`；
- Git；
- 可以通过登录节点访问的 Slurm 集群；
- 集群批准的非交互 SSH 认证方式；
- 配置中声明的本地与远端 Git 仓库。

不依赖真实 Slurm 的 SSH 集成测试还需要本机可执行 `sshd`、`ssh-keygen` 和 `ssh-keyscan`。

## 快速开始

复制公开示例，生成不会被 Git 跟踪的站点配置：

```bash
cp configs/cluster.example.json configs/cluster.local.json
chmod 600 configs/cluster.local.json
```

`configs/*.local.json` 已写入 `.gitignore`。不要提交真实用户名、主机名、home 路径、私有仓库 URL、密钥或 token。

默认保持规划模式：

```json
"activation": {
  "mode": "planning"
}
```

先运行本地测试并查看固定 action：

```bash
python3 -m unittest discover -s tests -v
python3 scripts/cluster_harness.py list-actions
```

## 没有 Slurm 账号时如何测试 SSH 链路

可以使用仓库内的回环 SSH 集成测试，不需要集群账号、Docker 或公网服务器：

```bash
CXL_HARNESS_RUN_SSH_INTEGRATION=1 \
  python3 -m unittest discover -s tests \
  -p 'test_ssh_loopback_integration.py' -v
```

该测试只在 `127.0.0.1` 上临时启动一个 OpenSSH `sshd`，并在临时目录中生成一次性 ED25519 host/client keys。测试结束后服务和临时文件都会被清理。它会真实验证：

- `BatchMode=yes` 下的公钥认证；
- `StrictHostKeyChecking=yes` 与隔离的 `known_hosts`；
- Harness 的 SSH option 白名单与转发禁用设置；
- `check-ssh` 的远端 hostname/username 核验；
- 通过真实 SSH 调用模拟的只读 `scontrol show node -o`；
- `discover-x86` 对 x86 节点输出的解析和选择；
- 本地 JSON 审计记录的生成。

它不能证明真实 Slurm 的 `squeue`/`scontrol` 行为、`srun` 调度、集群网络策略、远端 Git 同步、GPU/NUMA 性能或站点合规性。上述部分仍需在获得账号和管理员许可后，于真实环境逐级验证。

## 三阶段启用

### 1. `planning`

不允许 SSH 或其他远端操作。公开示例默认使用此模式。

### 2. `readonly-probe`

确认站点策略后，将本地配置改为：

```json
"activation": {
  "mode": "readonly-probe"
}
```

此时只允许：

```bash
python3 scripts/cluster_harness.py check-ssh
python3 scripts/cluster_harness.py discover-x86
```

两条命令仅在登录节点执行有超时的身份和 Slurm 节点元数据查询，不分配资源、不检查项目仓库，也不进入计算节点。

### 3. `active-existing-allocation`

用户手动创建 allocation 并记录 job ID 后，在独立本地配置中锁定准确的分区、节点和 CPU 数，再将模式改为 `active-existing-allocation`。首先验证：

```bash
python3 scripts/cluster_harness.py \
  --config configs/cluster.local.json \
  status --job-id JOB_ID

python3 scripts/cluster_harness.py \
  --config configs/cluster.local.json \
  run compute-probe --job-id JOB_ID
```

`compute-probe` 与具体 CPU 架构无关，不检查项目仓库，Harness 超时为两分钟。

## 同步已提交代码

`sync` 依次执行以下检查和操作：

1. 本地工作树干净且分支符合配置；
2. 从本地工作站 push 该分支；
3. 远端工作树干净且分支符合配置；
4. 登录节点从无凭据 URL 执行 `git fetch --no-tags`；
5. 只允许 `git merge --ff-only FETCH_HEAD`；
6. 验证远端 SHA 与本地 SHA 完全一致。

```bash
python3 scripts/cluster_harness.py \
  --config configs/cluster.local.json \
  sync --repo cxl
```

未提交的源码不会直接复制到集群，远端 clone 也不会向 GitHub push。

## 运行固定 action

```bash
python3 scripts/cluster_harness.py \
  --config configs/cluster.local.json \
  run ocean-tests --job-id JOB_ID
```

合并后的 stdout/stderr 会保存到 `artifacts/cluster-harness/`。审计记录包含 allocation 身份、Git revision、命令、起止时间、超时、退出状态和本地日志路径。

## 取回一个结果文件

```bash
python3 scripts/cluster_harness.py \
  --config configs/cluster.local.json \
  collect --repo cxl \
  --path runs/RUN_ID/CASE_ID/metrics.json
```

`collect` 每次只接受一个普通文件，不递归下载目录，不跟随符号链接，并在本地记录 SHA-256。

## 文档

- [详细工作流](docs/LOCAL_GIT_REMOTE_SLURM_WORKFLOW.md)
- [站点策略确认清单](SITE_POLICY_CHECKLIST.md)
- [安全策略](SECURITY.md)

## 当前限制

- SSH 授权仍然赋予远端账号原有的用户权限；Harness 不能代替服务端隔离。
- 固定 action 最终仍会执行普通仓库代码，运行前必须审查 commit。
- 不同集群的调度器配置和站点政策不同，示例配置不是任何站点的生产安全默认值。
- 回环 SSH 测试只验证传输和只读控制路径，不能替代真实 Slurm 端到端验收。
