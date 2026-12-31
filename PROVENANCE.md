# Turnstile 的来源与使用范围

## 内容清单

本题围绕唤醒顺序、身份隔离和回滚设计。调度票号、线程交错、槽位世代、取消和 panic 载荷均为本题构造。调度历史由动作集合枚举或用固定种子生成。 代码、题面、解法、变体、可执行评测与附图均为本次独立制作，使用 OpenAI Codex 辅助编写与审查。未购入或复制第三方题库、工程、图片、字体文件或企业资料。题内的 Rust 工程只有标准库依赖。无生产样本、真实账号、有效凭证或个人信息。

| 文件位置 | 内容的产生方式 |
| --- | --- |
| `turnstile/instruction.md`、`turnstile/environment/` | 自编需求和合成起始工程。两个题面逐字节一致。Cargo 生成无第三方包的锁文件 |
| `turnstile/solution/`、`turnstile/SOLUTION.md` | 本题的参考实现、回归测试与解法说明 |
| `turnstile/tests/`、`turnstile/RUBRIC.md` | 独立判分、边界输入、错误变体及冻结文件对照，详见机器可读的 `rubric.json` |
| `turnstile/trial/` | 独立上下文的 GPT-6 系列模型在 Codex 中作答。交付其原始工作副本、最终回复和试做登记 |
| `lab/`、`verify.py` | 为本题编写的观察程序、边界样本与复验入口 |
| `evidence/` | 本地实际运行的输出、判分及 Harbor 摘要。交互页面从本题记录制作，使用内联图形和系统字体，无联网资源 |

完整文件列表和逐文件 SHA-256 见 [files.json](evidence/files.json)。摘要表不含其自身及本地 Git 元数据。它便于识别误改，提交版本需要另行核对。

## 项目授权

在委托方与供方约定的交易范围内，允许使用本次新作进行 AI 模型训练、评测、改写与加工。足额收款后按该项目约定转交本次新作可转让的权利。下列基础工具与运行环境依各自许可使用，相关名称仅用于说明接口及复现环境。公开评测前请将参考解、验证器和试做档案与作答环境分开，以免答案进入评估输入。

## 工具来源

交付包只含环境定义和本题文件，不含工具二进制、容器镜像或第三方依赖源码。

| 工具 | 用途与原始许可 |
| --- | --- |
| [Rust 与 Cargo](https://www.rust-lang.org/policies/licenses) | Rust 2021 编译和测试。官方项目通常按 MIT 或 Apache-2.0 双许可，具体组件依上游标注 |
| [Python](https://docs.python.org/3/license.html) | 标准库判分与复验，PSF License Version 2 及分项声明 |
| [Harbor](https://pypi.org/project/harbor/0.32.0/) | 0.32.0 的任务与容器编排接口，[Apache-2.0](https://github.com/harbor-framework/harbor/blob/main/LICENSE) |
| [Docker Compose](https://github.com/docker/compose/blob/main/LICENSE) | 无网络运行，Apache-2.0 |
| [Rust 官方镜像](https://hub.docker.com/_/rust) 与 [Python 官方镜像](https://hub.docker.com/_/python) | `rust:1.93.1-slim-bookworm` 和 `python:3.11.12-slim-bookworm`。本次 Linux 运行的实际层摘要见 [harbor.json](evidence/harbor.json)。系统包各自的版权及许可保留在上游镜像内 |
