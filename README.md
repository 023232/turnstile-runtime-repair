# Turnstile · 修复批量执行器丢失的唤醒

某个请求已经收到应答，却再也没有被派发。请修复 Rust 协作执行器，既要保住轮询期间的第一次唤醒，也要让旧句柄、未消费批次、取消和异常退出在槽位复用后仍有明确的归属。

这是一道面向编码模型的专家级 Rust 工程题。建议先在浏览器中打开 [离线实验与评分对照](evidence/review.html)，然后复验原始交付目录。出题方、答题者和复核者所需文件分开存放。

## 一条命令复验

```sh
python3 -I -B verify.py --full
```

在工程根目录执行。使用 CPython 3.11 或更新版、Rust 1.93.1 和 Cargo，对应目标平台的标准库及链接器须预装。在已配置的 Windows x64 Rust 环境中可用 `py -3 -I -B verify.py --full`。请保留原始文件名、换行和目录结构，构建发生在临时目录。完整复验不需要下载 crate、安装 pip 包、使用模型密钥或运行 Docker。

命令逐一重建七份提交，重新编译并判分，核对返回码、奖励、完整 JSON、公开测试、程序输出和独立实验。标准输出为 JSON，`verified` 与 `full` 同时为 true 且进程退出 0 表示本次完整复验一致。拒绝样本应保持拒绝。复验失败时进程以非零状态退出，错误摘要写入标准错误。

- 仅核对文件与存档关系可用 `python3 -I -B verify.py`，不会重新执行 Rust。
- 只重放试做可用 `python3 -I -B verify.py --case trial`。下表最后一列是可换的样本名。
- 若需要留存复验结果，给完整命令添加 `--records ../review-turnstile`，使用交付目录以外尚不存在的路径。每份判分会单独落盘。

## 从一条记录看题目难点

观察 `inbox` 的两次派发。初始实现在第一次返回 Pending 后显示 `active=1 ready=0`，第二次取不到任务。修复后就绪数为 1，第二次返回 Ready 并释放最后一个槽位。初始版 6 个公开测试中应有 3 个失败。参考版通过这 6 个和另加的 17 个回归测试。

- 功能评测包括 6 个公开用例和 35 个隐藏用例。状态模型另外在用例内部枚举 16,807 条五步历史。这里按用例计分，未把枚举次数重复计入用例数。
- `lab/trace.rs` 用同步通道固定 A 轮询、两次唤醒与 B 入队的相对顺序。在第 7 个观察点，A 的状态第一次出现分歧。它还枚举四个未消费批次的 24 种归还顺序，且单独检查旧预留能否错误地消费复用槽位上的新任务。
- `lab/stress.rs` 用 4 个派发线程、1 个独立唤醒线程和 64 个槽位连续执行 6 轮。每轮复用相同槽位。逐任务检查不可重入与轮询次数，总计 384 个任务、12,288 次轮询、11,904 次跨线程唤醒器交接。

[逐步观察](lab/trace.rs) 和 [压力实验](lab/stress.rs) 使用公开接口。复验时仅在临时副本中将它们编译成示例，保持实际提交范围不变。[固定对照记录](evidence/observations.json) 保存测试计数、程序输出及轨迹摘要。声明的复杂度需结合源码审阅。确定性交错与压力测试不能穷尽并发执行。

## 通过与拒绝的边界

四轴顺序为代码质量、测试质量、修改范围、代码规范。总分须至少 92，并满足每一项 [Blocking Criteria](./turnstile/RUBRIC.md)。横线表示没有适用的实测计数。

| 样本与原始判分 | 四轴得分 | 回归数 | 变体检出 | 总分 | 结果 | 重放名 |
| --- | --- | ---: | ---: | ---: | --- | --- |
| [原始工程](evidence/grades/starter.json) | 0 / 0 / 8 / 8 | — | — | 16 | 拒绝 | `starter` |
| [参考解](evidence/grades/reference.json) | 56 / 28 / 8 / 8 | 17 | 10/10 | 100 | 通过 | `reference` |
| [GPT-6 独立试做](evidence/grades/trial.json) | 56 / 28 / 8 / 8 | 25 | 10/10 | 100 | 通过 | `trial` |
| [冻结文件多一行注释](evidence/grades/scope.json) | 0 / 0 / 0 / 0 | — | — | 0 | 拒绝 | `scope` |
| [参考实现配原始空回归](evidence/grades/empty.json) | 56 / 0 / 8 / 8 | — | — | 72 | 拒绝 | `empty` |
| [恰好达线的回归](evidence/grades/edge.json) | 56 / 20 / 8 / 8 | 12 | 6/10 | 92 | 通过 | `edge` |
| [遗漏异常类的回归](evidence/grades/gap.json) | 56 / 24 / 8 / 8 | 14 | 8/10 | 96 | 拒绝 | `gap` |

**只换测试，保持同一正确实现。** [达线回归](lab/edge.rs) 刚好通过。另一份 [遗漏一类的回归](lab/gap.rs) 虽得 96 分，却没有检出任何异常类错误。两份样本可分别用 `--case edge` 和 `--case gap` 核实。缺少测试、修改冻结文件和功能错误彼此分开检查。

## 模型输出与判分

独立的 OpenAI Codex 会话使用 GPT-6 系列模型。提供 [原始作答工程](turnstile/environment/project/) 和其中的题面，允许执行离线工具链与公开测试。工作副本与出题会话分开，未向试做模型展示参考补丁、隐藏用例或评分器。采用首次完整提交，模型可以在提交前自行调试。出题与试做使用同系列模型，未进行跨厂商比较。

- [最终回复](turnstile/trial/response.txt) 与 [提交的完整代码](turnstile/trial/workspace/) 保持原样。回复中的自述与评测运行结果分开记录。
- [试做登记](turnstile/trial/provenance.json) 列出任务输入、模型系列、时间和输出摘要。复验重放存档代码，不重新生成答案。
- [试做判分](evidence/grades/trial.json) 为 100/100，通过。阻断项为 无。每项得分及错误定位依实际运行报告核对。

## 作为评测题使用

| 需要核对的内容 | 文件与用途 |
| --- | --- |
| 作答输入 | [题面](turnstile/instruction.md) 和 [初始目录](turnstile/environment/project/)。题面含可复现示例和评分约束 |
| 环境 | [Harbor 任务](turnstile/task.toml)、[作答镜像](turnstile/environment/Dockerfile) 和 [独立验证镜像](turnstile/tests/Dockerfile) |
| 参考解 | [补丁](turnstile/solution/overlay/) 覆盖 `src/engine.rs` 和 `tests/regression.rs`。[解法说明](turnstile/SOLUTION.md) 解释关键不变量与复杂度 |
| 判分 | [可执行规则](turnstile/tests/rubric.json)、[评分程序](turnstile/tests/grade.py) 与 [评分及阻断细则](turnstile/RUBRIC.md) |
| 环境复核 | [Harbor 运行记录](evidence/harbor.json) 给出镜像、各提交的文件核对、起止时间、分数、奖励及报告摘要 |
| 来源与授权 | [PROVENANCE.md](PROVENANCE.md) 和 [逐文件摘要](evidence/files.json) |

给新的答题模型仅提供作答输入。请勿将整个仓库作为可搜索的答题目录。发布后的仓库含答案，封闭评测应在独立、断网且不挂载整仓的环境中执行。对外部提交，使用隔离验证环境，不在个人工作机直接执行任意来源的 Rust 代码。

### Harbor 复现

Linux 测试使用 Harbor 0.32.0、任务格式 1.4、Docker 与 Compose。预先备好两个定义文件指定的官方基础镜像。作答和验证分容器，构建步骤与运行时禁用网络。工作目录为 `/app`，验证资源位于 `/tests`，默认限制 2 CPU、2 GiB 内存。进入仓库根目录，在具备 Docker 权限的隔离环境执行以下命令。

```sh
harbor lint --output-format json turnstile
harbor trials start --path turnstile --agent nop --trials-dir ../turnstile-runs --delete
harbor trials start --path turnstile --agent oracle --trials-dir ../turnstile-runs --delete
```

若解压程序未保留可执行位，先执行 `chmod +x turnstile/solution/solve.sh turnstile/tests/test.sh`。`nop` 保留原版，预期奖励 0。`oracle` 执行参考补丁，预期奖励 1。另五组记录经离线 oracle 放入指定候选文件后运行相同验证器，均逐文件匹配 Harbor 导出的提交。这里的 oracle 仅负责放置答案。独立试做在此之前生成。

对自有新答卷，在独立验证容器内运行 `python3 -I -B /tests/grade.py /app /logs/verifier`。正常通过退出 0，拒绝退出 1。`--harbor` 模式用 `reward.txt` 区分两种结果。异常退出应检查工具链及日志。直接判分允许新答案，根目录的 `verify.py` 专门核对本版七份固定样本。
