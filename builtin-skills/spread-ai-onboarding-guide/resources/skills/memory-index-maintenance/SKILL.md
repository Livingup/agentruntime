---
name: memory-index-maintenance
description: >-
  需要创建、更新或维护项目的工程约束记忆文档（agents.md / AGENTS.md 与 .agent/ 下的业务需求规格约束、代码结构规范、UI 视觉基准与交互规范、全局与专题技术架构约束及可选分表/运维手册）时调用。本体系专门沉淀作为“因”的项目长期约束（需求不漂移、UI 风格不漂移、技术架构与性能监控基线不漂移），不承担文件级源码范围召回清单或白盒实现快照。内置 scripts/verify_memory_index.py 确定性校验脚本作为交付门禁。
---

# 工程约束记忆维护与防劣化技能 (Memory Index Maintenance Skill)

## 零、核心定位与写入边界（因果分离原则）

1. **只记“因（长期约束）”，不记“果（源码清单与实现快照）”**：
   - 本体系维护的唯一核心资产是**不能仅靠阅读源码可靠倒推的项目长期约束**：
     - **业务需求规格约束**（`.agent/01-business-and-features/`：限界上下文职责边界、`GBL-*` / `INV-*` 铁律、`[FEAT-ID]` 需求规格规则/异常边界/量化指标及业务级 `Cascade Links`）；
     - **代码结构与分层红线**（`.agent/02-code-structure/architecture-rules.md`：目录分层、放码位置决策表、共享能力唯一入口、`R-*` 静态依赖红线）；
     - **前端 UI 视觉基准与交互约束**（`.agent/03-ui-current-state/`：`00-design-system.md` 全局 Tokens 与公共组件、`assets/mockups/` 设计参考稿与 `assets/slices/` 视觉资产、`pages/page-*.md` 宏观布局与交互体验红线）；
     - **技术架构、性能与可观测性约束**（`.agent/04-tech-decisions/`：`00-tech-architecture.md` 全局运行期宪法与 `Target vs Legacy` 演进豁免表、`tech-*.md` 非平凡技术机制契约与禁止项）；
     - **独立运维与环境边界**（`.agent/05-ops-and-env/`：双运行态、端口与网络边界，按需加载）。
   - **明确不负责**：**不维护文件级源码路径列表，也不在文档中复述单文件内部实现或 JSX 组件树结构**。项目源码范围与单文件完整实现语义统一由 `codebase-rag`（`git-file-knowledge-sync`）+ 搜索与源码实读负责。

2. **免改短路门槛（避免无效维护与散落漏改）**：
   - 若本次任务仅为**纯内部逻辑 Bug 修复、代码内部重构、私有函数或子组件拆分重命名**，且确认**已有约束文档可被下一个全新会话稳定找到、未改变任何对外业务需求规格、模块目录前缀归属、UI 视觉基准/交互红线或技术架构契约**，则 `.agent/` **保持零修改**（收尾仅需按 `git-file-knowledge-sync` 同步变更文件的知识描述并写明零约束变化核验依据）。

3. **修改者亲自闭环铁律（严禁借 `owned_paths` 甩锅或“写交接清单留到合并时”）**：
   - **谁修改、谁沉淀、谁过门禁**：只要本次实现新增或变更了长期约束（安全红线、状态边界、配置语义、接口契约、UI 视觉基准或技术架构机制），**修改者本人必须亲自落盘至 `.agent/` / `AGENTS.md` 并跑通 `verify_memory_index.py`（`FAIL=0`）**；
   - **严禁将业务源码的 `owned_paths` 当作免改 `.agent/` 的借口**：除非工单显式书面禁止触碰 `.agent/`，否则更新与自身改动对应的约束文档属于修改者固有闭环职责；
   - **严禁“写一份待办交接清单”就按完成交卷**：若确因显式写盘禁令或真实并行写冲突暂时无法写入公共 `.agent/` 文档，必须在交付前明确上报 **`BLOCKED`（注明哪条约束、涉及哪份文档、请求放行或当场排清冲突）**；没有实际落盘与校验通过结果，严禁宣称闭环或完成。

---

## 一、记忆文档维护的五大黄金铁律（Anti-Rot Laws）

### 铁律 1：维护「当前生效的唯一终态 (Current Truth)」且严禁白盒代码复述
- **原地覆写已作废规则（防新旧规则打架）**：需求规格或架构契约发生变更时，直接将已作废条款原地改写为当前生效的新规则，严禁保留「曾经是 A、现在改成 B」的变更流水账。
- **有效约束细节 100% 保留（严禁模糊概括）**：凡当前依然生效的业务分支、异常拦截条件、状态码语义、量化指标阈值与架构禁止项，必须完整准确记录，严禁为省篇幅改成“做好参数校验/异常处理”之类的空话。
- **去白盒化禁令**：`01` 业务需求规则与 `03` 页面规范只描述**外部可观测行为、业务状态、边界阈值与视觉/交互规则**，**严禁堆砌下划线私有方法/属性名（如 `_xxx`）、内部 Store 辅助函数名、测试文件路径或 JSX 组件嵌套流水账**。
- **冲突裁决标准（区分客观事实与目标红线）**：
  1. **已生效外部契约与阈值参数以源码为准**：对外接口路径、状态码、已生效配置默认阈值等客观事实须与真实源码核对一致；
  2. **架构红线与目标约束高于存量老代码**：业务边界（`GBL-*`/`INV-*`）、依赖红线（`R-*`）、主事件循环纯度、池隔离、单向依赖 DAG 与监控日志准入标准，**绝不允许为迁就存量老代码而降格放宽**。发现存量代码违背目标约束时，保持目标约束不变，并在 `04-tech-decisions/00-tech-architecture.md` 的 **`Target vs Legacy` 演进豁免表**中冻结旧写法范围与迁移方向；
  3. **源码未见实现的条款不擅自删改**：无法确认是「待实现目标约束」还是「已废弃旧规」时先向用户确认。

### 铁律 2：模块目录映射与显式引用资产 100% 真实存在（Zero Ghost References）
- **以“模块目录前缀映射”替代“全量文件清单”**：在 `.agent/01-business-and-features/00-domain-boundaries.md` 的业务域总表中，为每个业务域声明稳定的**所属模块目录前缀**（多仓工作区必须带子仓库前缀，如 `agentruntime/src/agent_runtime/lasp_client/`、`agent-frontend/src/features/lasp-hub/`），作为源码与业务域约束之间的双向锚点。
- **零幽灵引用**：文档中出现的任何模块目录前缀、内部 `.md` 引用、`.agent/03-ui-current-state/assets/` 下的 `mockups`/`slices` 视觉资产路径，以及 `02`/`04` 中显式指认的少量 `*(架构标杆样板)*` 文件路径，必须在磁盘上 100% 真实存在；目录或资产重命名/删除必须在同一次任务内同步更新。

### 铁律 3：单点事实源，严禁跨文档重复抄写（Single Source of Truth）
- **业务边界与需求规格** 只写在 `.agent/01-business-and-features/`；
- **代码分层、放码落点与静态红线** 只写在 `.agent/02-code-structure/`；
- **Design Tokens、设计稿与页面视觉/交互红线** 只写在 `.agent/03-ui-current-state/`；
- **全局运行期宪法与非平凡技术机制契约** 只写在 `.agent/04-tech-decisions/`；
- **独立运维与环境事实** 只写在 `.agent/05-ops-and-env/`。
- **严禁把同一套技术机制同时抄进 `01` 和 `04`**；跨文档一律通过 **`文件路径#锚点ID`** 引用。

### 铁律 4：显式标注业务级「跨功能级联钩子 (`Cascade Links`)」
- 只要功能 A 的执行在业务规则上必须连带触发、通知或受制于功能 B（例如建号必须初始化默认工作空间、归档场景必须联动注销外部受管会话），必须在功能 A 下显式声明 `级联依赖功能单元（Cascade Links）`。下线或合并 `FEAT-ID` 时必须反向清理所有引用方。

### 铁律 5：收尾变更清单反向防漏核对（Anti-Omission Check）
- 代码开发完成后，严禁仅凭印象拍脑袋猜改哪份记忆文档：
  1. 先执行 `git status` / `git diff --name-only` 获取本次实际变更的源码与资产路径（若当前尚非 Git 仓库，则以本次实际新增/修改的文件清单作为过筛基线，不得因无 `git diff` 跳过过筛）；
  2. 将变更路径按**模块目录前缀**映射回 `00-domain-boundaries.md` 对应的业务域 `domain-*.md`、前端路由对应的 `page-*.md` 及关联 `tech-*.md`，形成**受影响约束文档候选单**；
  3. 结合本次用户需求与实现中新确立的契约/红线逐一过筛候选单：确认是否改变了业务规格、UI 基准或技术契约——有则亲自精准更新唯一归属文档并跑通校验门禁（若确遇显式写禁令或并行写冲突须立即报 `BLOCKED` 申请放行，绝不以交接清单代替闭环），确认零变化才跳过。

---

## 二、变更分类决策树：本次迭代改了什么，就更新哪张表

| 本次迭代发生的变更类型 | 必须更新的目标记忆文档 | 具体更新动作 |
| :--- | :--- | :--- |
| **0. 纯内部 Bug 修复、代码内部重构、函数/子组件拆分重命名（未改变需求规格、模块目录、UI 规范或技术契约）** | **无需修改 `.agent/`** | 跳过 `.agent/` 更新，仅按 `git-file-knowledge-sync` 同步变更文件的 `codebase-rag` 知识。 |
| **1. 新增全新的业务域或功能单元（`FEAT-ID`）** | ① `AGENTS.md`（及 `.agent/00-domain-index/*.md`）<br>② `01-business-and-features/00-domain-boundaries.md`（新域时）与 `domain-{m}.md` | 在路由表新增 `FEAT-ID` 行；新域时在 `00-domain-boundaries.md` 登记职责边界与模块目录前缀；在 `domain-{m}.md` 新增四字段 `[FEAT-ID]` 规格块。 |
| **2. 修改既有功能的业务需求规格、状态机、异常边界或量化阈值** | `01-business-and-features/domain-{m}.md` | 找到对应 `[FEAT-ID]` 的「当前生效的业务需求约束」，将已作废条款**原地替换**为最新外部可观测规格，不混入私有代码符号。 |
| **3. 新增/重命名/下线顶层业务模块目录，或更换架构标杆样板文件** | ① `01-business-and-features/00-domain-boundaries.md`<br>② `02-code-structure/architecture-rules.md` / `04-tech-decisions/` | 同步更新模块目录前缀映射及 `02`/`04` 中引用的 `*(架构标杆样板)*` 路径，确保零死链。 |
| **4. 新增/修改 UI 设计稿（`mockups`）、切图（`slices`）、页面宏观布局、交互状态机或全局 Design Tokens** | `03-ui-current-state/pages/page-{view}.md`<br>（全局 Token / 公共组件变动更 `00-design-system.md`） | 落盘定稿视觉资产后，更新该页面的视觉基准图引用、宏观布局约束、四态交互规则与体验禁止项（不抄写 JSX 组件树与内部 Hook 名）。 |
| **5. 引入或调整非平凡技术机制（并发锁、幂等、缓存、分片、流式渲染、最终一致性等）** | ① `04-tech-decisions/tech-{topic}.md`<br>② `01-business-and-features/domain-{m}.md`（仅挂指针） | 在 `04` 新建/更新机制文档（启用依据 + 强制契约 + 核心不变量与禁止项），在关联 `[FEAT-ID]` 挂载指针。*(注：普通 CRUD 严禁建 `tech-*`)* |
| **5b. 调整全局运行期技术架构（事件循环纯度、线程/池隔离、依赖 DAG、监控日志准入、`Target vs Legacy` 边界）** | ① `04-tech-decisions/00-tech-architecture.md`<br>②（涉及静态红线时）`02-code-structure/architecture-rules.md`<br>③ `AGENTS.md`（计数变化时） | 更新 L1 全局技术架构宪法与演进豁免表，同步静态 `R-*` 红线及 `AGENTS.md` 计数声明。 |
| **6. 调整项目整体分层模型、放码规则或跨模块调用红线** | `02-code-structure/architecture-rules.md`（及受影响的 `04` 落点术语） | 更新目录职责表、放码位置决策表、共享能力唯一入口与 `R-*` 禁令。 |
| **7. 下线或合并业务域 / `FEAT-ID`** | ① `AGENTS.md` 与 `00-domain-index/*.md`<br>② `01-business-and-features/`<br>③ 全部引用方文档 | `FEAT-ID` 永不复用；删除下线节点与路由行，**反向清理**所有引用它的 `Cascade Links` 及 `03`/`04` 反向指针；代码仍有历史残留时在终态规则或 `Target vs Legacy` 中明确标注冻结边界。 |

---

## 三、各文档的内容结构规范与字段级模板

### 3.1 `AGENTS.md`（L0 总路由枢纽）与 `.agent/00-domain-index/*.md`（L0.5 大域分表）
- **定位与体积熔断**：`AGENTS.md` 为常驻入口，严控体积防截断，只放项目定位、L1 全局宪法入口表、业务域总导航表与记忆裁决铁律。
- **`FEAT-ID` 规模较大时拆入 `.agent/00-domain-index/*.md`**：每行包含 `FEAT-ID`（`FEAT-{域缩写}-{两位数字}`）、功能名称、5~8 个高命中率日常业务触发词、所属 `domain-*.md#锚点`、关联 `page-*.md` 与 `tech-*.md`（无则填 `—` 或 `无`）。`AGENTS.md` 总表内禁止写不带数字后缀的裸 `FEAT-XXX`。
- 独立运维手册固定剥离至 `.agent/05-ops-and-env/`，不塞入 `AGENTS.md` 正文。

---

### 3.2 `.agent/01-business-and-features/` 编写规范
1. **`00-domain-boundaries.md`**：定义全系统业务域划分、每个域“负责什么 / 绝不负责什么”、**所属模块目录前缀（多仓带子仓库前缀）**、域间协作关系与全局业务铁律（`GBL-*`）。
2. **`domain-{module}.md`**：由 **「一、业务域职责边界与领域铁律 (`INV-*`)」** 和 **「二、业务功能单元明细 (`FEAT-ID`)」** 构成。每个 `[FEAT-ID]` 节点固定包含以下 **4 个纯约束子字段**（缺一不可）：

```markdown
### [FEAT-IAM-01] 功能名称
- **业务目标**：一句话定义该功能在业务上的核心职责与边界。
- **当前生效的业务需求约束（Current Truth Rules）**：
  1. [正常主流程分支 A]：明确前置条件 -> 触发动作 -> 外部可观测业务结果。
  2. [正常主流程分支 B]：...
  3. [边界与异常拦截规则]：明确拒绝条件、状态码与错误语义。
  4. [已确认的量化指标约束（如有）]：如并发规模、单文件大小上限、重试次数、超时阈值等。
- **级联依赖功能单元（Cascade Links）**：列出执行本功能时在业务规则上必须连带触发、校验或通知的其他 `FEAT-ID` 及原因（无则填 `无`）。
- **关联外部索引指针**：
  - 前端目前 UI 现状：`.agent/03-ui-current-state/pages/page-xxx.md`（纯后端功能填 `无`）
  - 技术架构抉择：`.agent/04-tech-decisions/tech-xxx.md`（仅遵循基线的常规功能填 `无`）
```

---

### 3.3 `.agent/03-ui-current-state/pages/page-{view}.md` 编写规范
- **核心目的**：配合 `00-design-system.md`（全局 Design Tokens、主题类名、公共基础组件目录）与 `assets/` 视觉资产，守住页面的**视觉基准、宏观布局与交互一致性**，禁止退化为抄写 JSX 组件树与内部 Hook 名。
- 包含以下 **3 个固定板块**（与 `ui-design-standard` 对齐）：

```markdown
# [页面名称] 前端 UI 视觉基准与交互规范

## 1. 视觉基准与宏观布局约束（Visual Baseline & Layout）
- **页面级 UI 设计参考稿**：`.agent/03-ui-current-state/assets/mockups/mockup-{view}.png`（及状态稿 `mockup-{view}@{state}.png`；尚无设计稿填 `无`）
- **宏观布局与响应式结构**：简述分栏/网格结构、容器尺寸边界、三端自适应规则及使用的核心主题 surface token。

## 2. 交互状态机与体验红线（Interaction States & Guardrails）
- **四态与关键交互闭环**：明确加载态、空状态、错误态、未知态（如适用）的表征要求，以及关键用户操作的状态流转契约。
- **体验红线与禁止项**：明确后续迭代严禁破坏的 UI/交互铁律（例如：常驻视图严禁按路由卸载、严禁展示内部技术哈希 ID、单层卡片禁嵌套等）。

## 3. 视觉与媒体资产映射表（Visual Assets Manifest）
- 若页面存在真实落盘的专用切图（`.agent/03-ui-current-state/assets/slices/...`）或媒体资源，列出资产路径、用途与尺寸/防抖要求；纯 Token 驱动无额外切图时直接写 `无`。
```

---

### 3.4 `.agent/04-tech-decisions/` 编写规范
1. **`00-tech-architecture.md`（L1 全局技术架构宪法）**：包含冲突裁决铁律、进程形态与通用性能/可观测性准入基线、主事件循环与核心协程纯度铁律、核心子系统线程模型与池隔离总表、运行期模块单向依赖 DAG、以及 **`Target vs Legacy` 演进豁免表 + `tech-*.md` 全景索引**。
2. **`tech-{topic}.md`（L2 非平凡技术机制）**：普通 CRUD 严禁建档；仅针对高并发/幂等/锁/缓存/分片/流式传输/虚拟化/跨上下文一致性等复杂机制建立，固定包含 **① 启用依据与背景坑点**、**② 选定的技术方案与强制契约**（可指认 1 个符合 Target 标准的 `*(架构标杆样板)*` 文件路径）、**③ 核心不变量与禁止项**。

---

### 3.5 `.agent/02-code-structure/architecture-rules.md` 编写规范
- 全项目分层词汇、仓库边界、目录职责映射、「新增代码放哪」决策表（可附关键层的 `*(架构标杆样板)*` 路径）、共享能力唯一入口与 `R-*` 静态依赖禁令的唯一权威来源。

---

## 四、确定性校验脚本（强制交付门禁）

每次更新记忆文档后，**必须**运行 `scripts/verify_memory_index.py` 且拿到 `FAIL=0` 方可交付。

### 4.1 校验项说明

| 编号 | 检查内容 | 失败修复方式 |
| :--- | :--- | :--- |
| `C2` | **显式路径与视觉资产存在性（零幽灵引用）** | 检查文档反引号中引用的仓库路径/模块目录（`--path-prefix`）及 `.agent/` 内部资产路径（如 `mockups/*.png`、`slices/*`、标杆样板文件）在磁盘上是否真实存在；重命名或删除后必须同步更新或移除 |
| `C6` | **路由表与 `FEAT-ID` 定义双向一致** | 补齐缺失的路由行或 `[FEAT-ID]` 定义块，消除重复登记 |
| `C7`/`C8` | **路由表锚点与 `page-*` / `tech-*` 链接可解析** | 修正目标文件名、锚点 ID 或映射前缀 |
| `C9` | **`FEAT` 四字段结构完整性（逐块校验）** | 按 `### [FEAT-ID]` 逐块检查 4 个标准约束字段齐全且无重复定义 |
| `C10`/`C11` | **`Cascade Links`（含多行列表）与全文无悬空 `FEAT-ID`** | 功能下线/合并时反向清理所有悬空引用 |
| `C12` | **内部 `.md` 引用零死链（反引号 + Markdown 链接）** | 同步修正改名或删除后的 `.md` 引用路径 |
| `C13` | **文档计数声明与磁盘实际文件数一致** | 以磁盘真实数量修正文档中的计数描述 |
| `C14` | **业务域总表与模块目录前缀映射（传 `--boundary-doc`）** | 确保每份 `domain-*.md` 均在 `00-domain-boundaries.md` 登记且带有效模块目录前缀 |
| `C15` | **UI 页面规范三节结构完整性（传 `--page-doc`）** | 确保每份 `page-*.md` 具备「视觉基准与宏观布局约束 / 交互状态机与体验红线 / 视觉与媒体资产映射表」三节 |

### 4.2 参考调用示例

```bash
python <memory-index-maintenance 技能目录>/scripts/verify_memory_index.py \
  --repo-root . \
  --doc '.agent/**/*.md' --doc 'AGENTS.md' \
  --path-prefix agentruntime --path-prefix agent-frontend \
  --feat-doc '.agent/01-business-and-features/domain-*.md' \
  --boundary-doc '.agent/01-business-and-features/00-domain-boundaries.md' \
  --page-doc '.agent/03-ui-current-state/pages/page-*.md' \
  --route-doc '.agent/00-domain-index/*.md' \
  --anchor-base '.agent/01-business-and-features' \
  --link-base 'page-::.agent/03-ui-current-state/pages/' \
  --link-base 'tech-::.agent/04-tech-decisions/' \
  --count-claim '(\d+)\s*篇非平凡技术机制::.agent/04-tech-decisions/tech-*.md'
```

---

## 五、约束记忆更新完成后的人工自检清单

脚本绿灯（`FAIL=0`）仅证明“无死链、无悬空编号、字段齐全”，交付前还须核对以下 4 条语义质量门禁：

1. **[ ] `git diff` 反向防漏检验**：本次改动涉及的所有模块目录对应的业务域 `domain-*.md`、前端页面 `page-*.md` 与 `tech-*.md` 是否均已过筛，没有遗漏实际发生变化的规则或契约？
2. **[ ] 纯约束与去白盒化检验**：新增或修改的条款是否均为外部可观测规格、视觉基准或架构红线，没有混入私有变量/函数名、JSX 组件树抄写，也没有把 `04` 的技术细节重复抄进 `01`？
3. **[ ] 唯一终态与 `Target vs Legacy` 纯度检验**：是否原地覆写了作废旧规（无流水账），且未将存量老代码的妥协写法反向写成合法规范？
4. **[ ] 级联完整性检验**：新增跨模块业务联动时是否在 `Cascade Links` 中显式声明？下线/合并节点时是否反向清理干净？
