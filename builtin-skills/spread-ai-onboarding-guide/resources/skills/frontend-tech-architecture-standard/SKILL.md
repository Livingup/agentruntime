---
name: frontend-tech-architecture-standard
description: 前端技术架构设计准则。前端技术架构设计时使用；设计方案涉及渲染性能、长列表、高频实时数据、流式传输与流式对话、富文本渲染、请求与缓存、加载性能、内存、大文件与本地存储、安全、可观测性时使用，用于判断哪些必须做、哪些满足条件才做，以及怎样做。不涉及 UI 视觉设计。
---

# 前端技术架构设计准则

定位：前端代码架构回答“代码放在哪里”，本准则回答“前端在渲染性能、实时数据、流式内容、加载、内存、安全方面采用什么方案”。

---

## 一、使用规则

### 1.1 先确认依据

依据来源：
- 实测数据：浏览器 Performance 面板、框架 Profiler、线上 Web Vitals 和长任务监控
- 用户确认的数据规模：例如单个会话的消息数、推送频率、文件大小、同时在线的数据流数量
- 需求本身就决定了场景的：例如流式对话、实时行情、大文件上传，直接按对应章节实现

没有依据时：
- 只做基线（第二节），其余按最简方案实现
- 在设计方案中列出所做的假设，请用户确认
- 不凭猜测引入虚拟列表、Worker、Service Worker、IndexedDB

### 1.2 两类内容

- **基线**（第二节）：任何规模都必须做。
- **按条件启用**（第三节起）：满足启用条件才引入。每引入一项，都在设计方案中写明依据的指标和对应的启用条件。

### 1.3 其他规则

- 文中阈值都是经验值，以实测为准。
- 项目已经采用的方案，如虚拟列表库、Markdown 解析库、服务端状态库，新代码沿用，不另起一套。
- 文中的库名（TanStack Query、react-virtuoso、DOMPurify 等）只是示例，以项目实际技术栈为准。
- 代码放在哪里，见第十六节，与前端代码架构规范对应。

---

## 二、基线（任何规模都必须做）

| 类别 | 要求 |
|---|---|
| 主线程 | 单次同步任务不超过 50ms；超过的拆分执行或移到 Worker |
| 重渲染 | 状态放在最小的使用范围；高频变化的数据不放在会引起大范围重渲染的位置（全局 context、页面根组件） |
| 列表 | 数据分页加载，不一次渲染没有上限的列表 |
| 请求 | 设超时；组件卸载或参数变化时取消请求；只采用最后一次请求的结果；只自动重试幂等的读请求 |
| 资源释放 | 订阅、定时器、事件监听、Observer、数据流、Worker、Object URL 在卸载时全部释放 |
| 不可信内容 | 用户内容、模型输出、URL 参数、第三方数据一律按不可信处理，未经净化不得插入 HTML |
| 凭证 | 前端代码和构建产物中不得包含密钥；长期凭证不存 localStorage |
| 错误 | 全局捕获并上报错误；局部渲染错误不得导致整页白屏 |
| 构建与发布 | 路由级代码分割；静态资源文件名带哈希、长期缓存，HTML 不缓存；处理发版后分包加载失败的情况 |
| 可观测性 | 上报 JS 错误、接口错误、Web Vitals，并带版本号；请求携带 TraceId |

---

## 三、按条件启用：决策总表

| 问题 | 保持简单的情形 | 启用条件（经验值） | 递进方案 | 禁止 |
|---|---|---|---|---|
| 长列表 | 数据少、滚动流畅 | 同时渲染数百项以上；或单项较重（富文本、图片），滚动掉帧 | `content-visibility` → 虚拟列表（固定高度 → 动态高度） | 渲染全部历史数据 |
| 高频更新 | 每秒更新少于数次 | 更新频率接近或超过帧率；或造成掉帧 | 缓冲后按帧合并 → 细粒度订阅 → Worker 解析 | 每收到一条消息就更新一次状态 |
| 重计算 | 单次 < 50ms | 单次任务 > 50ms | 分片执行、让出主线程 → Worker | 在主线程同步处理大数据 |
| 流式传输 | 一次性返回即可接受 | 需求要求逐步展示，如模型输出、长任务进度 | fetch 流式读取 → WebSocket（需要双向或多路复用时） | 不可取消；每个 token 更新一次状态 |
| 富文本 | 内容短且静态 | 内容长、流式增长、包含代码、公式或图表 | 缓存解析结果 → 分块增量解析 → 重型块延迟渲染 → Worker 解析 | 每次增量都全文重新解析；未净化就插入 |
| 首屏加载 | LCP ≤ 2.5s | 首屏 JS 过大（gzip > 200KB）或 LCP 超标 | 路由分割（基线）→ 重型库按需加载 → 预加载关键资源 | 首屏同步加载编辑器、图表、公式等重型库 |
| 大文件 | 小文件直接上传 | 文件 > 10MB，或网络不稳定 | 直传对象存储 → 分片并发 → 断点续传 | 把整个文件读进内存再处理 |
| 本地持久化 | 不需要 | 需求要求保存草稿、离线可用、在本地缓存大量数据 | IndexedDB → Service Worker | 把大数据或敏感数据存进 localStorage |

---

## 四、渲染性能

### 4.1 预算

- 60fps 下每帧约 16ms，其中留给 JS 的时间约 10ms。
- 超过 50ms 的任务算长任务，会让输入响应变慢。
- 指标目标：INP ≤ 200ms，CLS ≤ 0.1。

### 4.2 控制重渲染

- 状态放在最小的使用范围，不把高频状态提升到共同的父组件。
- 组件只订阅自己用到的那部分数据，使用 store 的 selector 或按 key 订阅，不整体订阅。
- 列表项组件做记忆化（React 用 `memo`），并保持传入的 props 引用稳定。其他组件先实测，确实有性能问题再做记忆化，不默认全部加。
- 解析结果、计算结果这类派生数据，按输入做缓存，不在每次渲染时重新计算。

### 4.3 保持输入响应

- 标记非紧急更新，例如筛选结果、大列表重算（React 用 `startTransition` / `useDeferredValue`）。
- 搜索、联想这类输入加防抖；滚动、拖拽这类处理按帧节流。

### 4.4 布局与动画

- 不在同一段代码里交替读写布局属性，读和写分开批量执行，避免强制同步布局。
- 动画只使用 `transform` 和 `opacity`。
- 异步加载的内容（图片、图表、代码块）要预留尺寸，避免布局跳动。

### 4.5 重计算

- 可以拆开的任务，分片执行，每片之间让出主线程（`scheduler.yield`、`setTimeout`、`requestIdleCallback`）。
- 解析大 JSON、Markdown、代码高亮、计算文件哈希、数据聚合，放到 Worker 执行。大块二进制数据用 Transferable 传递，避免复制。
- 大数据量的图表使用 Canvas 或 WebGL，并做降采样。

---

## 五、长列表与虚拟化

### 5.1 选型

| 方案 | 适用 |
|---|---|
| 分页，全部渲染 | 当前页项目少、渲染轻 |
| `content-visibility: auto` 加 `contain-intrinsic-size` | 项目在数百以内，希望保留原生滚动和页内搜索 |
| 虚拟列表（固定高度） | 项目很多，高度一致 |
| 虚拟列表（动态高度） | 项目很多，高度不一，如聊天消息、富文本卡片 |

### 5.2 虚拟列表规则

- 列表项使用稳定的业务 ID 作为 key，不使用数组下标。
- 动态高度：先用估算高度渲染，再用 ResizeObserver 测量实际高度，按 key 缓存。内容变化后（流式增长、图片加载完成）重新测量。
- 可视区域上下各多渲染几屏（overscan），避免快速滚动时出现空白。
- 在头部插入数据（加载更早的数据）时，保持当前可视位置不跳动：使用虚拟列表库提供的前插能力，或者在绘制前用新旧 scrollHeight 的差值补偿 scrollTop。
- 从别的页面返回时恢复滚动位置：按 key 定位，不按像素定位。
- 已知限制：虚拟列表中不在渲染范围内的内容，浏览器的页内搜索找不到。需要搜索功能时，由应用自己实现，搜到后调用“滚动到指定项”。

### 5.3 无限加载

- 使用游标分页。
- 限制内存中保留的页数。超出后丢弃离可视区域最远的页，滚动回来时重新加载。

---

## 六、高频实时数据

### 6.1 消息分类

| 类型 | 示例 | 处理 |
|---|---|---|
| 追加型 | 流式 token、日志、聊天消息 | 必须全部保留，并且按顺序处理 |
| 状态型 | 行情价格、进度、在线状态 | 按 key 合并，只保留最新值 |

### 6.2 缓冲与按帧提交

- 收到的消息先放进缓冲区，不直接更新状态。
- 每帧最多提交一次（`requestAnimationFrame`）。页面在后台时 rAF 会暂停，改用定时器，以较低频率（如 250ms）提交。
- 追加型消息在提交时批量合并；状态型消息在进入缓冲区时就按 key 覆盖。
- 缓冲区要有上限：
  - 状态型超出上限时，丢弃中间值。
  - 追加型积压过多时，停止逐条处理，改为向服务端请求快照，重新同步。

### 6.3 订阅粒度

- 数据按 key 规范化存储，组件只订阅自己对应的 key。
- 高频数据不放进全局 context。

### 6.4 负载

- 消息量大时（经验值：每秒数千条，或每秒数据量达 MB 级），把消息解析和聚合移到 Worker，主线程只接收合并后的结果。
- 页面不可见时，暂停非关键订阅，或降低频率；恢复可见时，先重新同步，再继续接收增量。
- 追加型数据在内存中保留上限（环形缓冲），显示时使用虚拟列表。

---

## 七、流式传输

### 7.1 选型

| 方案 | 适用 |
|---|---|
| fetch 加 ReadableStream（SSE 格式） | 服务端单向推送，需要 POST 请求体或自定义请求头，如模型对话 |
| EventSource | 服务端单向推送，GET 请求就够，也不需要自定义请求头 |
| WebSocket | 需要双向通信，或需要在一个连接里复用多路数据流 |

同时存在多条数据流时，注意 HTTP/1.1 下同一个域名最多只有 6 个并发连接。这种情况下使用 HTTP/2，或者改成一条连接多路复用。

### 7.2 解析

- 字节转文本使用流式解码（`TextDecoderStream`，或 `TextDecoder` 的 `stream: true`），避免多字节字符被切断后变成乱码。
- 按事件分隔符切分帧。不完整的帧保留在缓冲区，等后续数据到达后再拼接。
- 注释行、心跳帧，只用来刷新空闲计时，不作为业务事件处理。

### 7.3 生命周期

- 每条数据流都绑定一个 AbortController。以下情况必须中止：用户停止、组件卸载、路由切换、发起新的请求替代当前请求。
- 中止前端连接不一定能停止服务端的生成。需要停止服务端生成时，调用服务端的停止接口。
- 超时分两种：
  - 首包超时：迟迟收不到第一个事件
  - 空闲超时：一段时间内收不到任何数据，包括心跳
- 断线后重连，使用指数退避加随机抖动。服务端支持续传时，按最后收到的事件 ID 或偏移量续传（`Last-Event-ID`）。不支持续传时，等流结束后拉取完整结果。
- 长时间的数据流，要处理凭证中途过期：流开始前确保凭证有效，重连前刷新凭证。

### 7.4 需要与后端约定

- 事件带类型、所属对象 ID、递增序号。
- 能够续传，或能够按 ID 获取完整结果。
- 提供停止接口。
- 服务端和代理关闭响应缓冲（例如 Nginx 设置 `X-Accel-Buffering: no`），否则前端收到的内容会攒成一大段再到达。
- 定期发送心跳，间隔小于链路上的空闲超时。

---

## 八、流式对话页面

适用于模型对话、agent 执行过程这类页面：内容逐步生成，历史消息多，消息里包含富文本。

### 8.1 处理链路

```
网络流 → 流式解码与切帧 → 事件校验（按序号去重、检查缺口）→ 缓冲区
      → 按帧合并提交 → 流式消息状态（只更新当前这条消息）
      → 分块增量解析 → 块级缓存渲染 → 尺寸变化 → 滚动跟随
```

每一层只做自己的事。任何一层都不得每收到一个 token 就触发一次渲染。

### 8.2 事件协议

- 事件类型：
  - `message_start`
  - `delta`（按内容分段区分：正文、推理、工具调用参数）
  - `tool_call`
  - `tool_result`
  - `message_end`（携带最终内容摘要或用量）
  - `error`
- 每个事件都带 `messageId` 和递增的 `seq`。
- 前端处理：
  - 序号不大于已处理序号的，丢弃，视为重复。
  - 出现序号缺口时，把这条消息标记为待同步。流结束后按 ID 拉取完整消息，覆盖本地内容。

### 8.3 状态模型

- 消息结构：`{ id, role, status, parts[] }`。
  - status：`pending`、`streaming`、`done`、`error`、`aborted`。
  - parts 按内容分段：文本、推理、工具调用、工具结果、附件。
- 历史消息放在服务端状态缓存里，按会话分页加载。
- 正在生成的消息放在模块 store 里，按 messageId 存储。这条消息还没有持久化，不算重复保存服务端数据。收到 `message_end` 后，把最终消息写入历史缓存，同时从 store 中删除。
- 用户发送的消息先用客户端临时 ID 乐观插入，服务端确认后替换成正式 ID。
- 按会话隔离数据流。切换会话时，后台的数据流是继续接收还是中止，二选一，在设计方案中写明。

### 8.4 控制更新频率

- delta 先进入缓冲区，按 6.2 的规则每帧合并提交一次。
- 只有正在生成的那条消息的组件订阅流式状态；历史消息组件做记忆化，不受影响。
- 流结束或中止时，立即提交缓冲区里剩下的内容。
- 如果要做平滑的逐字显示，显示速度要和到达速度分开控制：
  - 积压超过阈值时，加快显示速度追上进度。
  - 流结束时，立即显示全部内容。
  - 默认按到达的速度显示，不做平滑。

### 8.5 增量富文本

- 按块切分，块指段落、代码块、列表、表格等：
  - 已完成的块，解析一次后缓存，内容不变就不再重新渲染。
  - 只有最后一个还没完成的块，会随新内容重新解析。
- 长消息只对最后一个未完成块开始的那部分文本重新切分，不每次从头切分全文。
- 最后一个块语法不完整时（未闭合的代码块、加粗、表格、链接），显示前临时补全，避免闪烁和布局跳动。补全只影响显示，不修改原文。
- 代码高亮、公式、图表这类重型块，等块完整后再渲染。生成过程中，代码块先按纯文本等宽显示。
- 其余规则见第九节。

### 8.6 滚动

- **跟随底部**：用户位于底部附近时（经验值 80px 以内），内容增长后自动滚到底部。用户向上滚动后停止跟随，回到底部附近时恢复跟随。
- 自动滚动由内容尺寸的变化触发，用 ResizeObserver 监听，每帧最多滚动一次，不按 token 触发。
- 用户正在向上滚动或选择文本时，不得强制滚动。
- 加载更早的消息时，保持当前可视位置不变（见 5.2）。
- 异步内容加载完成导致高度变化时（图片、高亮、图表），靠预留尺寸加重新测量来保持位置。非虚拟列表的场景，同时启用 CSS `overflow-anchor`。
- 使用虚拟列表时，优先使用库自带的跟随底部和前插能力，不自己再实现一套。

### 8.7 历史消息

- 打开会话时只加载最近一页，向上滚动时用游标加载更早的消息。
- 消息数量达到长列表的启用条件时（见第三节），使用动态高度的虚拟列表。
- 重型块的渲染结果（高亮后的 HTML、公式、图表）按内容哈希缓存，缓存设 LRU 上限。已完成的消息重新进入可视区域时，直接使用缓存。

### 8.8 错误与中止

- 出错或中止时，保留已经收到的内容，把消息标记为 `error` 或 `aborted`，并允许重新生成。
- 工具调用失败只标记对应的分段，不影响整条消息。
- 每个块都有独立的渲染错误边界。某个块渲染失败时，降级显示原文，不影响整条消息和整个列表。

---

## 九、富文本渲染

### 9.1 安全

- 模型输出和用户内容都是不可信内容：
  - 不允许原始 HTML；或者用白名单净化（如 DOMPurify）。
  - 在 Worker 中解析时，使用基于 AST 的白名单净化（如 rehype-sanitize）。
- 链接只允许 `http`、`https`、`mailto` 协议。外部链接加 `rel="noopener noreferrer"`。
- 需要预览模型生成的 HTML 或应用时，放进带 `sandbox` 的 iframe，最好使用独立的域名。

### 9.2 解析成本

- 解析结果按内容哈希缓存，同样的内容不解析第二次。
- 长文档在 Worker 中解析，主线程只负责渲染解析结果。
- 解析器和渲染器保持稳定的块结构和 key。已完成的块不重新挂载，避免丢失用户的文本选择和复制状态。

### 9.3 重型内容

- 代码高亮、公式、图表的库按需动态加载，不放进首屏包。
- 进入可视区域后再渲染。渲染结果缓存。渲染失败时降级显示原文。
- 超长的代码块限制最大高度，在块内滚动。行数极多的代码块，块内也做虚拟化。
- 图片懒加载，并预留尺寸。

---

## 十、请求与数据缓存

- 使用服务端状态库管理请求：相同请求自动去重，按数据的时效性设置 `staleTime`。
- 请求函数接收取消信号，并传给底层请求。参数变化时，旧请求自动取消。
- 只自动重试读请求，使用退避策略；4xx 不重试；写请求不自动重试。
- 乐观更新必须能在失败时回滚。
- 可以预测用户下一步操作时（悬停、进入下一步前），按需预取数据。
- 缓存设回收时间（`gcTime`）；无限列表限制保留的页数。

---

## 十一、加载性能与发布

### 11.1 加载

- 路由级代码分割属于基线。编辑器、图表、公式、Markdown 扩展、PDF 预览等重型库，一律动态加载。
- 定期分析构建产物，排除重复依赖，确保 tree shaking 生效。
- 首屏关键资源预加载，非关键资源延后加载。
- 图片按显示尺寸输出，使用现代格式，并懒加载。
- 指标目标：LCP ≤ 2.5s，INP ≤ 200ms，CLS ≤ 0.1。

### 11.2 发布

- 静态资源文件名带内容哈希，长期缓存；HTML 不缓存。
- 发版后，旧页面加载分包可能失败，因为旧文件已不存在。捕获动态加载错误后刷新一次页面，并用标记防止循环刷新。
- 构建产物中不得包含 sourcemap。sourcemap 上传到监控平台。
- 高风险功能加开关，可以按比例灰度开放。

---

## 十二、内存与资源生命周期

- 基线：卸载时释放全部资源（见第二节）。
- 长时间打开的页面，如对话页、看板、监控大屏，测试时检查内存增长：
  - 反复执行典型操作后做内存快照对比，确认没有持续增长。
  - 确认没有残留游离的 DOM。
- 所有前端缓存都设上限，按 LRU 淘汰，包括解析结果、渲染结果、图片 Object URL。
- 不要让闭包、全局变量、事件回调长期持有大对象。

---

## 十三、大文件与本地存储

### 13.1 上传

- 优先使用预签名 URL 直传对象存储，不经过业务服务转发。
- 大文件分片上传，限制并发数。每个分片失败后单独重试。
- 需要断点续传时，按文件哈希加分片序号记录进度。文件哈希在 Worker 中增量计算。
- 不把整个大文件读进内存。

### 13.2 下载

- 大文件由服务端生成后下载，或者流式下载，不在前端内存中拼接大的 Blob。

### 13.3 本地存储

| 存储 | 用途 |
|---|---|
| localStorage | 少量、非敏感的同步配置，如主题、语言 |
| IndexedDB | 大量或结构化的数据，如草稿、本地缓存的历史记录 |

- 本地数据带版本号，结构变化时做迁移。
- 处理存储配额不足的错误。
- 退出登录时清除用户相关的本地数据。
- 多个标签页之间需要同步状态时（如登录状态），使用 BroadcastChannel。

---

## 十四、安全（基线）

- **XSS**：依靠框架默认的转义；不可信内容未经净化不得插入 HTML（见 9.1）。
- **凭证**：优先使用 `httpOnly`、`Secure`、`SameSite` 的 Cookie。使用 Bearer Token 时，只保存在内存中，靠刷新机制续期。
- **CSRF**：基于 Cookie 认证时，使用 `SameSite` 加 CSRF Token。
- **密钥**：前端环境变量对所有人可见。模型 API Key 等密钥只能保存在后端，由后端代理调用。
- **CSP**：配置内容安全策略。第三方脚本加 SRI 校验。
- **跨窗口通信**：`postMessage` 必须校验 origin。
- **跳转**：登录后跳转之类的地址参数，按白名单校验，防止开放重定向。

---

## 十五、可观测性

- **错误捕获**：错误边界、`window.onerror`、`unhandledrejection`、资源加载失败。上报时附带版本号、路由、匿名化的用户标识、TraceId。
- **性能**：采集线上用户的 Web Vitals；用 PerformanceObserver 采集长任务。
- **接口**：请求携带 TraceId。失败的请求记录 TraceId，方便和后端日志对应。
- **流式场景**（按需）：首 token 耗时、断流率、重连次数、生成期间的长任务次数。

---

## 十六、代码放置

与前端代码架构规范对应：

| 技术机制 | 位置 |
|---|---|
| 流式连接：fetch 流读取、SSE 解析、WebSocket、心跳、重连、多路分发 | `shared/realtime` |
| 按帧合并调度、LRU、哈希、分片执行等通用工具 | `shared/lib` |
| Markdown 分块解析、语法补全、净化 | `shared/lib/markdown` |
| 富文本渲染组件、虚拟列表、代码块、公式和图表渲染 | `shared/ui` |
| 跟随底部、尺寸监听等通用 hook | `shared/hooks` |
| 通用 Worker（解析、高亮、哈希） | `shared/workers` |
| 业务专用 Worker | `modules/<m>/workers` |
| 事件 DTO 转换、订阅、开始和停止数据流的请求 | `modules/<m>/api` |
| 正在生成的消息 | `modules/<m>/store` |
| 流式会话编排：发送、按帧提交、停止、重试、结束时写入缓存 | `modules/<m>/hooks` 中的操作 hook |
| 本地存储封装 | `shared/lib/storage`；业务数据的本地读写放在 `modules/<m>/api` |
| 分片上传 | `shared/lib/upload`；获取签名、合并分片的请求放在 `modules/<m>/api` |
| 错误上报、Web Vitals 采集 | `shared/lib/monitor`，在 `app/providers` 中初始化 |
| 分包加载失败处理 | `app/router` |

---

## 十七、示例（TypeScript / React）

示例只用来说明规则，具体写法以项目现有代码为准。

### 17.1 流式读取与切帧（shared/realtime）

```ts
export interface StreamEvent { event: string; id?: string; data: string }

// 假设服务端以 "\n\n" 分隔事件
export async function readEventStream(
  url: string, body: unknown, onEvent: (e: StreamEvent) => void, signal: AbortSignal,
 ): Promise<void> {
  const res = await fetch(url, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json', Accept: 'text/event-stream' },
    body: JSON.stringify(body),
    signal,
  });
  if (!res.ok || !res.body) throw new SysError('流式请求失败');

  const reader = res.body.pipeThrough(new TextDecoderStream()).getReader();
  let buffer = '';
  for (;;) {
    const { value, done } = await reader.read();
    if (done) break;
    buffer += value;
    let idx: number;
    while ((idx = buffer.indexOf('\n\n')) >= 0) {
      const frame = parseFrame(buffer.slice(0, idx));
      buffer = buffer.slice(idx + 2);
      if (frame) onEvent(frame);
    }
  }
}

function parseFrame(raw: string): StreamEvent | null {
  let event = 'message';
  let id: string | undefined;
  const data: string[] = [];
  for (const line of raw.split('\n')) {
    if (line.startsWith(':')) continue; // 注释或心跳
    const i = line.indexOf(':');
    const field = i < 0 ? line : line.slice(0, i);
    const value = i < 0 ? '' : line.slice(i + 1).replace(/^ /, '');
    if (field === 'event') event = value;
    else if (field === 'data') data.push(value);
    else if (field === 'id') id = value;
  }
  return data.length ? { event, id, data: data.join('\n') } : null;
}
```

### 17.2 按帧合并提交（shared/lib）

```ts
export function createFrameBatcher<T>(flush: (items: T[]) => void) {
  let queue: T[] = [];
  let scheduled = false;

  const run = () => {
    scheduled = false;
    const items = queue;
    queue = [];
    if (items.length) flush(items);
  };

  return {
    push(item: T) {
      queue.push(item);
      if (scheduled) return;
      scheduled = true;
      // 后台标签页中 rAF 会暂停，改用低频定时器
      if (document.hidden) setTimeout(run, 250);
      else requestAnimationFrame(run);
    },
    flushNow: run,
  };
}
```

### 17.3 流式消息状态（modules/chat/store）

```ts
interface StreamingMessage { id: string; text: string; lastSeq: number; needResync: boolean }
interface Delta { messageId: string; seq: number; text: string }

interface ChatStreamState {
  messages: Record<string, StreamingMessage>;
  applyDeltas: (deltas: Delta[]) => void;
  remove: (id: string) => void;
}

export const useChatStreamStore = create<ChatStreamState>((set) => ({
  messages: {},
  applyDeltas: (deltas) => set((s) => {
    const next = { ...s.messages };
    for (const d of deltas) {
      const m = next[d.messageId];
      if (!m || d.seq <= m.lastSeq) continue;                        // 重复，丢弃
      if (d.seq !== m.lastSeq + 1) {                                 // 出现缺口，结束后拉取完整消息
        next[d.messageId] = { ...m, needResync: true };
        continue;
      }
      next[d.messageId] = { ...m, text: m.text + d.text, lastSeq: d.seq };
    }
    return { messages: next };
  }),
  remove: (id) => set((s) => {
    const { [id]: _, ...rest } = s.messages;
    return { messages: rest };
  }),
}));

// 组件只订阅自己那条消息
// const text = useChatStreamStore((s) => s.messages[id]?.text ?? '');
```

### 17.4 分块增量渲染（shared/ui）

```tsx
export function StreamingMarkdown({ text, streaming }: { text: string; streaming: boolean }) {
  // splitBlocks 用 Markdown lexer 按块切分；长消息可只从最后一个未完成块开始重新切分
  const blocks = useMemo(() => splitBlocks(text), [text]);
  return (
    <>
      {blocks.map((block, i) => {
        const open = streaming && i === blocks.length - 1;
        return (
          <BlockErrorBoundary key={i} fallback={<pre>{block}</pre>}>
            <MarkdownBlock source={open ? repairIncomplete(block) : block} deferHeavy={open} />
          </BlockErrorBoundary>
        );
      })}
    </>
  );
}

// 已完成的块 source 不再变化，memo 跳过重新渲染
const MarkdownBlock = memo(function MarkdownBlock(
  { source, deferHeavy }: { source: string; deferHeavy: boolean },
 ) {
  const html = useMemo(() => renderSanitized(source, { highlight: !deferHeavy }), [source, deferHeavy]);
  return <div dangerouslySetInnerHTML={{ __html: html }} />; // renderSanitized 内部已完成白名单净化
});
```

### 17.5 跟随底部（shared/hooks）

```ts
export function useStickToBottom(
  container: RefObject<HTMLElement>, content: RefObject<HTMLElement>, threshold = 80,
 ) {
  const stuck = useRef(true);
  useEffect(() => {
    const el = container.current;
    const inner = content.current;
    if (!el || !inner) return;

    const onScroll = () => {
      stuck.current = el.scrollHeight - el.scrollTop - el.clientHeight < threshold;
    };
    let frame = 0;
    const ro = new ResizeObserver(() => {
      if (!stuck.current || frame) return;
      frame = requestAnimationFrame(() => {
        frame = 0;
        el.scrollTop = el.scrollHeight;
      });
    });

    el.addEventListener('scroll', onScroll, { passive: true });
    ro.observe(inner);
    return () => {
      el.removeEventListener('scroll', onScroll);
      ro.disconnect();
      cancelAnimationFrame(frame);
    };
  }, [container, content, threshold]);
  return stuck;
}
```

---

## 十八、自检清单

- [ ] 引入的每一项按条件启用的方案，都有实测数据、用户确认或需求场景作为依据；没有依据的已列为假设
- [ ] 沿用了项目已有的技术方案
- [ ] 基线全部满足：没有长任务，请求可以取消、有超时，资源全部释放，不可信内容已净化，前端没有密钥，错误有兜底和上报
- [ ] 高频数据先缓冲，再按帧合并提交；组件按 key 细粒度订阅
- [ ] 数据流可以取消，有首包超时和空闲超时，重连有退避；停止生成时调用了服务端停止接口
- [ ] 流式事件按序号去重，出现缺口时会重新同步；结束后消息从 store 转入历史缓存
- [ ] 富文本已完成的块不重复解析；未完成的块做了显示层补全；重型块等完整后再渲染；每个块都有错误边界
- [ ] 跟随底部由尺寸变化触发，每帧最多滚动一次；用户向上滚动后不强制滚动；加载更早消息时位置不跳动
- [ ] 长列表达到启用条件时使用了虚拟化，key 稳定，高度按 key 缓存
- [ ] 前端缓存都有上限；长时间打开的页面检查过内存增长
- [ ] 重型库按需加载；发版后的分包加载失败有处理；构建产物中没有 sourcemap
- [ ] 代码位置符合第十六节
