---
name: task-orchestrator
description: 中枢大脑（task-orchestrator）的跨项目通用编排经验容器。在维护动态问题图拆解粒度、契约先定策略、在途工单实时同步与独立红队验收经验时按需读取，经用户确认后方可写入新条目。
metadata:
  display-name: Task Orchestrator 通用编排经验
  version: "0.1.0"
---

# Task Orchestrator 通用编排经验

本 Skill 是 `task-orchestrator` 在长期跨项目多 Agent 编排实践中沉淀**稀疏行为增量（Sparse Behavior-Delta）**的专属容器。

## 使用与写入边界

- **只保存**跨项目可复用、非显而易见且能明确改变未来编排决策与治理动作的架构策略。
- **严禁保存**单项目的业务规则、目录路径、接口定义、配置参数或环境事实（单项目长期记忆写入专属 `memory.md` 或由 `problem-worker` 同步到项目 `.agent/` / `AGENTS.md`）。
- **严禁保存**常规任务纪要或系统提示词中已规定的基础规则；写入前必须先向用户说明并获取明确确认。

## 当前已沉淀的通用编排经验

暂无。

## 经验条目格式

```markdown
### 经验标题

适用场景：触发该编排判断的具体情境。

行为策略：应当采取的拆图、契约、在途同步或验收动作。

检查点：执行中避免重犯的可核查判据。
```
