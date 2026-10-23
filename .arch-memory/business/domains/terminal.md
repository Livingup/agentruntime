# 终端 terminal

## 边界
- 负责：Agent 实例创建的 PTY 终端会话、命令执行与输出读取
- 不负责：终端宿主与场景身份（→ scene）

## 关键概念
- 终端实例：由某个 agent_instance 创建并持有的 PTY 会话，同一实例可有多个终端。
- 命令：提交到终端的一次执行，按退出结果判定完成或失败。
- Shell Integration：终端宿主在命令结束时写入的完成标记，是判定命令完成的唯一依据。
- 输出环：按块缓存终端近期输出的环形缓冲，读取支持尾部、分页、增量与检索模式。

## 状态流转
终端：idle →(提交命令) busy →(Shell Integration 完成标记) idle；关闭后保持 idle 并保留记录；删除后为 deleted。
命令：accepted → running →(退出码 0) completed；→(非 0 退出) failed；→(取消) cancelled；→(超时) timeout。

## 需求约束
- TERMINAL-01 终端操作必须显式提供 agent_instance_id，不得从 task、scene 或 communication_stream 推断归属。
- TERMINAL-02 终端列表仅限返回当前 agent_instance 创建的终端。
- TERMINAL-03 各平台终端必须使用平台唯一 shell：Windows PowerShell 5.1、macOS zsh、Linux bash；不得回退到其他 shell。
- TERMINAL-04 命令执行结果仅表示命令已发送，不得表示命令已完成；终端在 Shell Integration 完成标记出现前必须保持 busy。
- TERMINAL-05 终端读取必须受请求的等待预算限制；预算耗尽时必须返回当前已产生的输出与续读位置，不得继续阻塞。
- TERMINAL-06 活跃终端总数不得超过 200，单个 agent_instance 的活跃终端不得超过 16。
- TERMINAL-07 关闭终端必须保留终端记录并回到空闲状态；删除终端必须删除记录与输出数据。
