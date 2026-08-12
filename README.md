# Slurm Harness Generator

这是一个 Harness Engineering 工作环境生成器。你提供一个简要的项目介绍和少量测试命令，它会在目标项目中生成一套适合本地 Coding Agent 使用的工程契约；唯一的远端部分是通过 SSH 把已经提交的代码放到用户已有的 Slurm allocation 中测试，再把日志与结果带回本地分析。

它不是固定服务于 CXL、LLM 或某一个集群的执行脚本，而是为不同项目生成各自的 Harness 工作区。

> [!WARNING]
> Agent 始终运行在本地。生成的 adapter 不是远端安全沙箱，也不替代集群策略。启用真实集群访问前，必须确认站点允许集群外自动化工具发起受限 SSH 命令。

![Slurm Harness Generator 工作流](docs/workflow.svg)

## 输入与输出

最小输入包括：

- 项目目录；
- 项目名称；
- 一段项目简介；
- 本地测试命令（可对部分常见 Python、Node、Rust、Make 项目自动探测）；
- 需要在 Slurm 中运行的测试 action。

生成结果直接进入项目仓库：

```text
your-project/
├── AGENTS.md                         # Agent 首要入口
└── .harness/
    ├── PROJECT.md                    # 项目目标与边界
    ├── WORKFLOW.md                   # 本地开发 → Slurm 测试 → 本地分析
    ├── SLURM.md                      # 集群接入和命令说明
    ├── ACCEPTANCE.md                 # 完成标准与证据要求
    ├── SECURITY.md                   # 凭据、SSH 和集群策略边界
    ├── project.json                  # 测试 action 的机器可读契约
    ├── cluster.example.json          # 无真实信息的站点配置示例
    ├── generated-manifest.json       # 生成文件哈希，检测意外手工修改
    ├── .gitignore                    # 忽略本地集群配置和运行产物
    └── bin/
        └── slurm_harness.py          # 在本地运行的项目专用 adapter
```

Codex 会在工作前读取项目中的 `AGENTS.md`，所以生成器用它作为短入口，并把较长的项目、Slurm 和验收契约拆到 `.harness/`。[OpenAI 官方 AGENTS.md 文档](https://learn.chatgpt.com/docs/agent-configuration/agents-md)

## 快速生成一个工作环境

```bash
python3 scripts/harnessgen.py init \
  --project-root /path/to/your-project \
  --name "Tensor Replay" \
  --brief "读取 GPU tensor transfer trace，重放远端内存延迟并预测端到端性能。" \
  --local-test "python3 -m unittest discover -s tests -v" \
  --slurm-action "cpu-test=python3 -m unittest discover -s tests -v" \
  --slurm-action "replay-smoke=python3 scripts/replay.py configs/smoke.json" \
  --artifact-prefix results \
  --artifact-prefix runs
```

命令不是以一段 shell 文本写入 runtime；生成器会用 `shlex` 解析成 argv 数组，并把 action name、argv 和超时固化到 `.harness/project.json`。运行时 CLI 只能选择已生成 action 的名字，不能接收任意远端命令。

如果项目能被安全识别，可以省略测试命令。例如带 `tests/` 的 Python 项目会生成 `python3 -m unittest discover -s tests -v`；无法识别时生成器会停止并要求显式输入。

## 如何使用生成后的项目

### 1. Agent 在本地工作

从目标项目根目录启动 Agent。它会读取 `AGENTS.md` 和 `.harness/` 契约，在本地完成：

- 理解项目和任务；
- 编辑与格式化源码；
- 运行本地测试；
- 审查 diff；
- commit 并从本地 push。

Agent、Codex、IDE server、模型和持久服务都不放到集群上。

### 2. 填写本地集群配置

```bash
cp .harness/cluster.example.json .harness/cluster.local.json
chmod 600 .harness/cluster.local.json
```

填写固定 SSH target、Slurm user/partition/node、远端 clone 路径和无凭据 Git fetch URL。`cluster.local.json` 被忽略，不能提交真实账号、主机名、私有路径、密钥或 token。

### 3. 用户提供已有 allocation

Harness 不执行 `salloc`、`sbatch`、`scancel`、自动重投或续期。用户手动取得 allocation，把 job ID 提供给本地 Agent。

### 4. 本地 adapter 验证并运行测试

```bash
python3 .harness/bin/slurm_harness.py check-ssh
python3 .harness/bin/slurm_harness.py status --job-id JOB_ID
python3 .harness/bin/slurm_harness.py sync
python3 .harness/bin/slurm_harness.py run cpu-test --job-id JOB_ID
```

adapter 会验证：

- SSH username；
- job owner、RUNNING 状态、partition、node 和 CPU 数；
- allocation 剩余时间；
- 本地和远端 clean tree、branch、commit SHA；
- action 是否来自生成契约。

远端仓库只允许 `git fetch` 和 `git merge --ff-only`。测试通过 `srun --jobid` 进入精确匹配的 allocation，stdout/stderr 同时写入本地 `.harness/artifacts/`。

### 5. 取回额外结果

```bash
python3 .harness/bin/slurm_harness.py collect \
  --path results/CASE/metrics.json
```

路径必须位于生成时声明的 artifact prefix 下，后缀也必须在白名单中。adapter 拒绝目录递归、符号链接、路径穿越、超限文件和覆盖已有本地文件，并记录 SHA-256。

## 为什么仍然需要测试命令，而不只给项目简介

项目简介可以生成语义上下文和工作流文档，但不能安全、可靠地推断任意项目的构建命令、数据路径、GPU 数量和验收标准。让自然语言直接变成可执行 shell 会扩大命令注入和误用风险。因此本工具的原则是：

- 简介负责生成 Agent 上下文；
- 显式 argv 负责可执行测试；
- 站点配置负责资源与身份；
- 用户 job ID 负责授权一次具体计算；
- 日志和哈希负责验收证据。

后续可以增加交互式问答或基于仓库静态分析的建议，但建议必须先展示给用户，并作为明确 action 固化后才能运行。

## 更新已生成工作区

重新执行相同 `init` 命令并加 `--update`。生成器会利用 `generated-manifest.json` 验证旧文件；如果用户手工修改过 `.harness/` 中的生成文件或 `AGENTS.md` 的受管区块，它会拒绝覆盖。已有 `AGENTS.md` 中位于受管区块之外的项目规则会被完整保留。只有明确决定丢弃受管内容中的手工修改时才使用 `--force`。

```bash
python3 scripts/harnessgen.py init ... --update
```

生成出的 runtime 同样会核验 `project.json` 和自身文件哈希，用于发现不经生成器的意外修改。该 manifest 没有数字签名，不应被当作抵御恶意仓库提交的安全边界；代码审查与 commit provenance 仍然必不可少。

## 无 Slurm 账号时的端到端测试

仓库提供 opt-in 回环测试：生成一个全新临时项目，启动仅监听 `127.0.0.1` 的一次性 OpenSSH `sshd`，注入模拟 `scontrol`、`squeue` 和 `srun`，然后使用生成出来的 `.harness/bin/slurm_harness.py` 跑固定 action。

```bash
SLURM_HARNESS_RUN_SSH_INTEGRATION=1 \
  python3 -m unittest discover -s tests \
  -p 'test_generated_workspace_integration.py' -v
```

它真实覆盖：生成工作区、临时 ED25519 密钥、严格 host key、SSH 身份检查、模拟 allocation 校验、revision gate、固定 action、`srun` 分发、日志回传和清理。

它不能证明真实调度器、站点网络、远端 Git hosting、容器/modules、GPU/NUMA 或性能结果。获得 Slurm 账号和管理员许可后仍需真实验收。

## 生成器自身测试

```bash
python3 -m unittest discover -s tests -v
python3 -m py_compile \
  src/harness_generator.py \
  src/project_runtime.py \
  scripts/harnessgen.py
```

## 安全原则

- Agent 永远在本地。
- 没有任意远端命令 CLI。
- 只运行生成时固化的 action。
- 用户创建并明确提供 allocation。
- 所有 SSH forwarding 都关闭，并强制严格 host key。
- 登录节点只做短时身份、Slurm 状态和 Git fast-forward。
- 编译与测试只通过 `srun` 进入已验证 allocation。
- 远端失败后停止，不用 raw SSH 绕过。
- 集群规则含糊时保持 `planning` 并询问管理员。

更多站点确认问题见 [SITE_POLICY_CHECKLIST.md](SITE_POLICY_CHECKLIST.md)，漏洞报告和威胁模型见 [SECURITY.md](SECURITY.md)。
