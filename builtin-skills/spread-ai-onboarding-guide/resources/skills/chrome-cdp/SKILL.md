---
name: chrome-cdp
description: 基于 Chrome DevTools Protocol 的轻量级浏览器操作 CLI 工具与方法论。当需要检查、调试或操作 Chrome 浏览器中打开的页面时使用。
compatibility: Requires Node.js 22+ (uses built-in WebSocket)
metadata:
  display-name: Chrome CDP
  version: 0.3.0
---

# Chrome CDP

基于 Chrome DevTools Protocol 的轻量级浏览器操作 CLI。通过 WebSocket 直连 Chrome，无需 Puppeteer，支持 100+ 标签页，即时连接。

## 前提条件

- Chrome 启用远程调试：打开 `chrome://inspect/#remote-debugging` 并开启开关
- Node.js 22+（使用内置 WebSocket）

---

# 第一部分：cdp.mjs 命令参考

所有命令使用 `node "scripts/cdp.mjs"`。`<target>` 是 `list` 输出中标签页的 **targetId 前缀**（如 `6BE827FA`），前缀必须唯一，CLI 拒绝歧义前缀。

## 标签页管理

```bash
node "scripts/cdp.mjs" open <url>        # 新建标签页并导航到 URL，返回 targetId
node "scripts/cdp.mjs" list              # 列出所有打开的页面及其 targetId 前缀
node "scripts/cdp.mjs" stop [target]     # 停止后台守护进程
```

## 页面感知命令

```bash
node "scripts/cdp.mjs" snap <target>                     # 无障碍树快照（语义化结构）
node "scripts/cdp.mjs" html <target> [selector]           # DOM HTML（整页或指定元素）
node "scripts/cdp.mjs" shot <target> [file]               # 视口截图（默认 /tmp/screenshot.png）
```

## 内容提取命令

```bash
node "scripts/cdp.mjs" text   <target> <selector>         # 提取元素纯文本（去除 HTML 标签）
node "scripts/cdp.mjs" attr   <target> <selector> <name>   # 获取元素指定属性值
node "scripts/cdp.mjs" exists <target> <selector>          # 判断元素是否存在（true/false）
node "scripts/cdp.mjs" eval   <target> <expr>              # 在页面上下文执行 JS 表达式
node "scripts/cdp.mjs" net    <target>                     # 页面资源加载时序信息
```

## 页面交互命令

```bash
node "scripts/cdp.mjs" nav     <target> <url>                   # 导航到 URL，等待加载
node "scripts/cdp.mjs" back    <target>                         # 浏览器后退，等待加载
node "scripts/cdp.mjs" click   <target> <selector>              # 按选择器点击
node "scripts/cdp.mjs" clickxy <target> <x> <y>                 # 按 CSS 像素坐标点击
node "scripts/cdp.mjs" hover   <target> <selector>              # 鼠标悬停（不点击）
node "scripts/cdp.mjs" type    <target> <text>                  # 在焦点元素插入文本
node "scripts/cdp.mjs" scroll  <target> <sel|px|bottom|top>     # 滚动
node "scripts/cdp.mjs" wait    <target> <selector> [ms]         # 等待元素出现（默认 10000ms）
node "scripts/cdp.mjs" loadall <target> <selector> [ms]         # 反复点击直到元素消失
```

## 高级命令

```bash
node "scripts/cdp.mjs" evalraw <target> <method> [json]    # 直接透传 CDP 协议命令
```

## 坐标系

`shot` 输出原生分辨率图片：**图片像素 = CSS 像素 × DPR**。CDP Input 事件（`clickxy` 等）使用 **CSS 像素**。

```
CSS px = 截图图片像素 / DPR
```

`shot` 会输出当前页面的 DPR。典型 Retina 屏（DPR=2）：截图坐标除以 2。

## 命令注意事项

- **访问新页面优先用 `open` 而非 `nav`**：`open <url>` 直接通过 CDP 协议创建新标签页，不依赖已有标签页的连接状态。`nav` 需要先连接到已有标签页，部分后台标签页可能出现 `Timeout: Page.enable` 连接失败
- Chrome 首次访问标签页时弹出"允许调试"确认框，守护进程保持会话后续命令无需再次确认。守护进程 20 分钟无活动后自动退出
- `eval` 表达式尽量短（< 200 字符）。PowerShell 长命令会触发 `PSReadLine` 的 `ArgumentOutOfRangeException` 缓冲区溢出。复杂逻辑拆成多次短 eval；或写入临时文件用 `eval` 加载执行
- 避免跨多次 `eval` 使用索引选择器（`querySelectorAll(...)[i]`），DOM 变化后索引偏移。在一次 `eval` 中收集所有数据，或使用稳定选择器

---

# 第二部分：像人类一样操作浏览器

## 核心方法论

人类操作浏览器的本质是 **"先看再做，做完再看"**——不会闭着眼睛点击，也不会点完不看结果。

操作浏览器必须遵循以下循环：

```
┌──────────────────────────────────────────┐
│  1. 感知页面结构（snap + html）           │
│         ↓                                │
│  2. 理解页面内容（text/attr/eval + shot） │
│         ↓                                │
│  3. 执行操作（click/type/scroll/nav）     │
│         ↓                                │
│  4. 确认结果 → 回到第 1 步               │
└──────────────────────────────────────────┘
```

**绝对禁止**：
- 跳过感知直接操作（闭着眼睛点击）
- 基于过时信息连续操作（上次看到的不代表现在还在）
- 不确认结果就执行下一步（不知道成没成功就继续）

## 为什么必须循环

现代网页是**动态的**：
- **DOM 随操作变化**：点击按钮后，列表可能重排，旧选择器/索引失效
- **SPA 不刷新页面**：URL 变了但页面没有完全重载，DOM 是部分更新
- **动态加载**：内容通过 AJAX/WebSocket 异步渲染，操作后需要等待
- **虚拟滚动**：长列表（如社交媒体时间线）只渲染可见区域的少量 DOM 节点，滚出视口的节点被回收

不遵循循环的后果：选择器找不到元素、点错位置、读到旧数据、操作序列中途断裂。

---

# 第三部分：每一步的策略与经验

## 第一步：感知页面结构

**目的**：了解当前页面有什么元素、整体布局是什么样的——相当于人类"扫一眼页面"。

### 策略 A：无障碍树优先（绝大多数场景的首选）

```bash
node "scripts/cdp.mjs" snap <target>
```

**为什么首选 snap：**
- 返回页面的**语义化结构树**：标题（heading）、链接（link）、按钮（button）、输入框（textbox）、文本块（text）等
- 天然过滤装饰性 DOM（无意义的 div/span 嵌套），只保留有语义的节点
- 数据量远小于完整 HTML，处理效率高
- 类似人类"一眼扫过页面就知道有哪些可交互的元素"

**snap 能告诉你：**
- 页面上有哪些可点击的链接和按钮
- 有哪些输入框和表单控件
- 文本内容的层级结构（标题、段落）
- 元素的角色和状态（禁用、选中、展开/折叠等）

### 策略 B：DOM HTML 补充细节

```bash
node "scripts/cdp.mjs" html <target> <selector>
```

**什么时候需要 html：**
- snap 中某个区域的结构不够清晰，需要看精确的 HTML 标签和属性
- 需要了解 CSS 选择器路径来定位目标元素
- 需要看到 `data-*` 属性、`class` 名等 snap 不展示的信息

**关键规则：必须带 selector。** 整页 HTML 可能几万行，无法有效处理。用 snap 先定位感兴趣的区域，再用 `html <selector>` 获取该区域的细节。

### 组合感知模式

```
1. snap → 获取整体结构，定位关键区域和元素角色
2. html <selector> → 对 snap 中不够清晰的区域，获取精确 HTML 结构
```

### 特殊场景注意

- **iframe 页面**：snap 可能无法覆盖 iframe 内部内容，需要用 `eval` 或 `html` 深入检查
- **虚拟滚动列表**：snap 只能看到当前渲染的节点（通常 5-15 个），不代表列表全部内容
- **懒加载页面**：首次 snap 可能只有骨架屏，需要 `wait` 关键元素加载后再 snap

---

## 第二步：理解页面内容

**目的**：获取页面当前展示的具体内容——相当于人类"仔细阅读感兴趣的部分"。

### 视觉理解：截图

```bash
node "scripts/cdp.mjs" shot <target> [file]
```

**适用场景：**
- 判断页面整体视觉布局和元素空间位置
- 确认是否有遮挡弹窗（模态框、cookie 提示、广告）
- 辅助判断 snap/html 无法描述的视觉特征（颜色、图片内容、排版异常）
- 为 `clickxy` 提供坐标参考

**注意：** 截图只捕获当前视口，折叠以下的内容需要先 `scroll` 再 `shot`。

### 文本提取：精准获取可读内容

```bash
node "scripts/cdp.mjs" text <target> <selector>
```

**选择器粒度策略：**
- **太粗**（如 `body`）：拿到整页文本，噪音太多
- **太细**（如某个 span）：可能遗漏上下文
- **恰当**：用 snap 定位到的语义区域作为选择器（如 `article`、`main`、`[role="dialog"]`）

### 属性提取：获取结构化数据

```bash
node "scripts/cdp.mjs" attr <target> <selector> <name>
```

**常用提取模式：**
- 链接地址：`attr <target> "a.target-link" "href"`
- 图片链接：`attr <target> "img.avatar" "src"`
- 时间戳：`attr <target> "time" "datetime"`
- 自定义数据：`attr <target> "[data-id]" "data-id"`

### 批量提取：eval 模式

```bash
node "scripts/cdp.mjs" eval <target> "<js_expr>"
```

**适合 eval 的场景：**
- 需要一次提取多个元素的多个属性
- 需要对数据做计算或转换
- 单个 `text`/`attr` 命令无法完成的复杂查询

**eval 最佳实践：**
- 表达式 < 200 字符，避免 PowerShell 缓冲区溢出
- 返回结构化数据：`[...document.querySelectorAll('a')].map(a=>({text:a.textContent.trim(),href:a.href}))`
- 复杂逻辑拆成多次短 eval，每次只做一件事
- 超长逻辑写入临时文件，用 eval 加载执行

### 安全检查：操作前确认目标存在

```bash
node "scripts/cdp.mjs" exists <target> <selector>
```

- 在 click/text/attr 之前先确认目标存在
- 用于条件分支：`exists` 返回 true 才执行后续操作

### 组合理解模式

```
1. shot → 视觉概览，确认页面状态正常（无遮挡弹窗等）
2. text <selector> → 提取关键区域的文本内容
3. attr <selector> <name> → 提取链接、图片等结构化数据
4. eval → 批量提取或复杂查询（仅在单命令不够时使用）
```

---

## 第三步：执行操作

**目的**：基于对页面的充分理解，精准执行需要的交互——相当于人类"确认目标后动手操作"。

### 点击策略

```bash
node "scripts/cdp.mjs" click   <target> <selector>
node "scripts/cdp.mjs" clickxy <target> <x> <y>
```

**选择器点击（优先）：**
- 稳定性高，不受页面缩放/滚动影响
- 选择器来源：snap 中的元素角色 + html 中的精确路径

**坐标点击（备选）：**
- 无法用选择器定位时使用（如 canvas、SVG 内部元素）
- 坐标来自 `shot` 截图，必须 DPR 换算：`CSS px = 图片 px / DPR`

**点击前检查清单：**
1. `exists <selector>` 确认元素在 DOM 中
2. 确认元素未被遮挡（shot 检查是否有 modal/dialog 覆盖）
3. 元素在可见区域内（必要时先 `scroll <selector>` 滚动到位）

### 输入策略

```bash
node "scripts/cdp.mjs" type <target> <text>
```

**完整输入流程：**
1. `click <input-selector>` 聚焦到输入框
2. 如需清空已有内容：`eval` 执行选中全部 + 删除
3. `type "要输入的文本"`
4. `text` 或 `attr <input> "value"` 确认输入内容正确

**跨域 iframe 输入：** `type` 通过 `Input.insertText` 原生注入，天然支持。不要用 `eval` 设置 value（无法触发框架的事件监听）。

### 滚动策略

```bash
node "scripts/cdp.mjs" scroll <target> <sel|px|bottom|top>
```

**优先级：**
1. `scroll <selector>` — 滚动到指定元素（最精确）
2. `scroll bottom` / `scroll top` — 滚动到极端位置
3. `scroll <px>` — 滚动指定像素（最不精确，尽量避免）

**滚动后必须重新感知**：滚动改变了可见区域，之前 snap/shot 的信息已过时。

### 导航策略

```bash
node "scripts/cdp.mjs" open <url>                # 新建标签页（推荐！不占用已有标签页）
node "scripts/cdp.mjs" nav  <target> <url>       # 在已有标签页中导航（会覆盖当前页面）
node "scripts/cdp.mjs" back <target>             # 浏览器后退
```

**优先用 `open` 新建标签页**，而不是 `nav` 覆盖用户已有标签页。`open` 返回新标签页的 targetId，后续命令使用该 ID 操作。

- `nav` 和 `back` 都会等待页面加载完成后返回
- `back` 优于 `eval "history.back()"`（后者不等待加载）
- **SPA 注意**：有些 SPA 的 back 不会恢复之前的页面状态（如无限滚动列表的滚动位置丢失）

### 悬停策略

```bash
node "scripts/cdp.mjs" hover <target> <selector>
```

- 悬停后再 `snap`/`text`/`shot` 读取触发显示的内容
- 典型场景：tooltip、下拉菜单、"更多操作"按钮

### 等待策略

```bash
node "scripts/cdp.mjs" wait <target> <selector> [ms]
```

**什么时候必须 wait：**
- `click` 触发了页面跳转或内容加载
- `nav` 后目标内容是异步渲染的
- `scroll` 到新区域后内容需要懒加载
- 任何预期 DOM 会变化的操作之后

**wait 的选择器**：选操作后**应该出现的关键元素**作为等待目标，而不是随便一个元素。

---

## 第四步：确认结果

**目的**：验证操作是否成功，获取最新页面状态——相当于人类"操作完看一眼结果"。

### 确认策略

| 操作类型 | 确认方法 |
|---------|---------|
| click 按钮/链接 | `wait` 期望元素 → `snap` 确认新状态 |
| click 展开/折叠 | `exists` 检查展开内容 → `text` 读取 |
| type 输入 | `text <input>` 或 `attr <input> "value"` 确认 |
| scroll 滚动 | `snap` 或 `shot` 确认新的可见区域 |
| nav 导航 | `wait` 页面关键元素 → `snap` 确认到达目标页 |
| back 后退 | `snap` 确认回到之前的页面 |

### 异常处理

- **元素没出现**：`wait` 超时 → `shot` 截图查看实际页面状态 → 判断是否需要重试或换策略
- **点击无反应**：`shot` 确认是否有遮挡元素（弹窗、cookie 提示）→ 先处理遮挡再重试
- **页面报错**：`snap` + `shot` 获取错误信息 → 根据错误类型决定重试或上报
- **内容不符预期**：对比操作前后的 snap 差异 → 判断操作是否生效