---
name: backend-architecture-standard
description: 基于 COLA 分层的 DDD 后端代码架构规范，与语言无关，示例使用 Java。做后端代码架构设计，以及新增或修改后端代码时使用，用于确定分层依赖、代码组织、领域模型类型、逻辑归属、网关、事件、事务和错误处理的写法。
---

# 后端代码架构规范（COLA 分层 + DDD）

核心原则：业务规则写在聚合根里；跨聚合的规则、依赖外部上下文的规则写在领域服务里；用例编排、事务和持久化由 app 层调用网关完成。

术语：本规范中的“上下文”指限界上下文。一个限界上下文就是一个模型边界，领域模型的类型、ID 和术语只在该上下文内有效。

示例说明：规则与语言无关。文中的 Java 写法只用来说明规则，具体语言的写法以项目现有代码为准。构件后缀（如 `*CmdExe`、`*Gateway`、`*Assembler`）是角色名称，所有语言都使用同一套名称。

---

## 一、分层、依赖与代码组织

### 1.1 各层职责

| 层 | 定位 | 允许包含 | 不得包含 |
|---|---|---|---|
| `client` | 对外契约 | `*ServiceI`（对外接口）、`*Cmd`、`*Query`、`*DTO`、`*Message`（对外消息体） | 实现代码、领域对象、DO、技术框架代码 |
| `adapter` | 入站适配（协议接入） | `*Controller`、`*RpcServiceImpl`、`*Consumer`、`*Job`、全局错误处理、参数校验触发 | 业务规则、Gateway 调用、领域对象操作 |
| `app` | 用例编排 | `*AppService`、`*CmdExe`、`*QueryExe`、`*EventListener`、`*Assembler` | 业务规则计算、DAO/Mapper、DO、直接调用技术组件 |
| `domain` | 业务内核 | 聚合根、实体、值对象、枚举、`*DomainService`、`*Gateway`、`*QueryGateway`、`*View`、`*Criteria`、`*Event`、`*Factory` | 技术框架代码、Gateway 实现、DO、DAO/Mapper |
| `infrastructure` | 技术实现与防腐 | `*GatewayImpl`、`*Convertor`、`*DO`、DAO/Mapper、外部服务调用、技术配置 | 用例编排、业务规则 |
| 组装层 | 启动与装配 | 启动入口、依赖装配、全局配置 | 任何业务代码 |

Java 示例：组装层就是 `start` 模块。

### 1.2 依赖规则

```
adapter        → app, client
app            → domain, client
infrastructure → domain, 其他服务提供的 client
domain         → 无
client         → 无
组装层         → adapter, app, infrastructure（只在这里装配全部层）
```

- 除以上依赖外，各层之间不得有任何依赖。app 不得依赖 infrastructure，adapter 不得直接使用 domain 中的类型。
- domain 和 client 不得依赖任何技术框架。client 可以使用参数校验约束的声明。
- app 只能使用应用框架提供的事务、依赖注入能力，不得直接使用数据库、缓存、RPC、MQ 的客户端。
- 数据库、缓存、RPC、MQ、三方 SDK 这些技术组件，只能出现在 infrastructure 和 adapter 中。
- 统一响应结构、业务错误、技术错误的基础类型，属于公共组件，所有层都可以使用。

Java 示例：每层对应一个 Maven 模块 `<project>-<层>`。公共组件为 cola-component-dto（Response 系列、Command、Query、DTO 基类）和 cola-component-exception（BizException、SysException）。

### 1.3 代码组织

代码组织顺序为：先按层，再按上下文（`<ctx>`），最后按构件类型。只有所有上下文都通用的代码才放进 `common`。

| 层 | 构件目录 | 内容 |
|---|---|---|
| client | `<ctx>/api` | `*ServiceI` |
| | `<ctx>/dto/command` | `*Cmd` |
| | `<ctx>/dto/query` | `*Query` |
| | `<ctx>/dto/data` | `*DTO` |
| | `<ctx>/dto/message` | `*Message` |
| adapter | `<ctx>/web` | `*Controller` |
| | `<ctx>/rpc` | `*RpcServiceImpl` |
| | `<ctx>/mq` | `*Consumer` |
| | `<ctx>/job` | `*Job` |
| | `common` | 全局错误处理、RPC 错误转换、参数校验工具 |
| app | `<ctx>/service` | `*AppService` |
| | `<ctx>/command` | `*CmdExe` |
| | `<ctx>/query` | `*QueryExe` |
| | `<ctx>/listener` | `*EventListener` |
| | `<ctx>/assembler` | `*Assembler` |
| domain | `<ctx>/model/aggregate` | 聚合根 |
| | `<ctx>/model/entity` | 实体 |
| | `<ctx>/model/valobj` | 值对象 |
| | `<ctx>/model/enums` | 领域枚举、`*ErrorCode` |
| | `<ctx>/readmodel` | `*View`、`*Criteria` |
| | `<ctx>/event` | `*Event` |
| | `<ctx>/factory` | `*Factory` |
| | `<ctx>/service` | `*DomainService` |
| | `<ctx>/gateway` | `*Gateway`、`*QueryGateway` |
| | `common` | 聚合根事件能力、`DomainEvent`、`IdGateway`、`LockGateway`、`DomainEventGateway`、`PageResult` |
| infrastructure | `<ctx>/gateway/impl` | `*GatewayImpl` |
| | `<ctx>/convertor` | `*Convertor` |
| | `<ctx>/persistence/dataobject` | `*DO` |
| | `<ctx>/persistence/mapper` | DAO/Mapper |
| | `common` | 通用网关实现、技术配置 |

Java 示例：包路径为 `<base>.<层>.<ctx>.<构件目录>`，例如 `com.xx.domain.order.model.aggregate`。

### 1.4 结构示例（Java）

下面只示意结构，命名以本项目实际情况为准。

```
cola-live/
├── cola-live-client
│   └── client/live/
│       ├── api/LiveInteractServiceI             对外契约
│       └── dto/
│           ├── command/LiveLikeCmd              点赞命令
│           ├── query/LiveStatsQuery             统计查询
│           ├── data/LiveStatsDTO                统计出参
│           └── message/LiveLikedMessage         对外消息体
├── cola-live-adapter
│   ├── adapter/common/
│   │   ├── GlobalExceptionHandler               Web 错误出口
│   │   ├── RpcExceptionFilter                   RPC 错误出口
│   │   └── ValidatorUtil                        非 Web 入口参数校验
│   └── adapter/live/
│       ├── web/LiveInteractController           HTTP 入口
│       ├── rpc/LiveInteractRpcServiceImpl       实现 LiveInteractServiceI
│       ├── mq/LiveRecommendConsumer             MQ 入口
│       └── job/LiveStatsRefreshJob              定时入口
├── cola-live-app
│   └── app/live/
│       ├── service/LiveInteractAppService       用例门面
│       ├── command/LiveLikeCmdExe               点赞用例
│       ├── query/LiveStatsQueryExe              统计查询
│       ├── listener/LiveLikedEventListener      进程内事件处理
│       └── assembler/LiveStatsAssembler         DTO 转换
├── cola-live-domain
│   ├── domain/common/                           AggregateRoot、DomainEvent、IdGateway、LockGateway、DomainEventGateway、PageResult
│   └── domain/live/                             live 上下文
│       ├── model/aggregate/LiveSession          直播场次聚合根
│       ├── model/entity/LiveGoods               直播商品实体
│       ├── model/valobj/LiveStats               统计快照值对象
│       ├── model/enums/LiveStatus               场次状态
│       ├── readmodel/LiveStatsView              统计只读视图
│       ├── event/LiveLikedEvent                 点赞事件
│       ├── service/StoreFilterPolicyDomainService  门店准入策略
│       └── gateway/
│           ├── LiveSessionGateway               聚合加载与保存
│           ├── LiveStatsQueryGateway            只读查询
│           └── StoreGateway                     外部门店服务
├── cola-live-infrastructure
│   ├── infrastructure/common/                   IdGatewayImpl、LockGatewayImpl、DomainEventGatewayImpl、配置
│   └── infrastructure/live/
│       ├── gateway/impl/                        LiveSessionGatewayImpl、LiveStatsQueryGatewayImpl、StoreGatewayImpl
│       ├── convertor/LiveSessionConvertor       DO 与领域对象互转
│       └── persistence/
│           ├── dataobject/LiveSessionDO
│           └── mapper/LiveSessionMapper
└── cola-live-start
    └── LiveApplication                          启动入口
```

---

## 二、红线

违反任何一条的代码都不得合入。

### 2.1 依赖
- 不得存在 1.2 以外的依赖。
- domain 不得依赖任何技术框架。领域服务的装配由组装层负责。Java 示例中，domain 里唯一允许的框架标注是 `*DomainService` 上的 `@Component`；Lombok 这类只在编译期生效的工具可以使用。
- 依赖一律通过构造函数传入，不得使用字段注入，也不得使用全局单例。Java 示例：final 字段加 `@RequiredArgsConstructor`。
- client 不得依赖项目内的任何其他层。
- 不得让下层通用模块或被调方反向依赖上层业务域模型，也不得在下层保留指向具体上层实现的默认兜底 import；下层确需触发上层能力时，只在本层定义最小接口（SPI/Protocol），由组装层注入具体实现。

### 2.2 模型
- 聚合根和实体不得持有或调用任何 Gateway，也不得交给依赖注入容器管理。
- 聚合根和实体的状态只能通过业务方法修改，不得对外暴露可直接修改状态的方法或字段。Java 示例：不得使用 public setter、`@Data`、`@Setter`。
- 值对象必须不可变，修改时返回新实例。
- 不得绕过聚合根直接修改内部实体或值对象。
- 聚合之间只通过 ID 引用，不得持有其他聚合的对象。
- DO 不得离开 infrastructure。
- Gateway 的参数和返回值不得包含 DO、外部服务的原始数据结构（如原始 DTO、JSON 对象），也不得包含 client 中的类型。

### 2.3 逻辑
- app 层不得编写业务规则判断，不得深入对象属性做规则推演（见 3.2）。
- 一个写动作只对应一个 `*CmdExe`，CmdExe 之间不得互相调用。
- 写用例不得使用 `*QueryGateway` 或 `*View` 参与业务判定。
- 不得跨上下文引用对方的聚合根、实体、值对象、Gateway、CmdExe，也不得访问对方的表（见 3.7）。
- 不得在一个事务中跨上下文写入。
- 不得创建只做透传的领域服务。

### 2.4 错误
- 不得吞掉错误，不得写空的错误处理分支。
- Controller 中不得自行处理错误，一律交给全局错误处理。
- RPC 接口不得把内部错误透出给调用方，一律转换成失败响应。

---

## 三、归属判定

### 3.1 对象类型

```
新建一个对象：
├─ 用于对外传输吗？
│   ├─ 写操作入参 ─────────────► client  *Cmd
│   ├─ 读操作入参 ─────────────► client  *Query
│   ├─ 出参 ───────────────────► client  *DTO
│   └─ 对外发送的消息体 ─────────► client  *Message
├─ 映射数据库表吗？ ─────────────► infrastructure  *DO
├─ 只读查询的结果或条件吗？ ──────► domain/readmodel  *View / *Criteria
└─ 承载业务概念吗？
    ├─ 有限的业务取值集合 ───────► 领域枚举
    ├─ 已经发生的业务事实 ───────► 领域事件 *Event
    └─ 其他 ─────────────────────► 按 3.3.2 判定：聚合根 / 实体 / 值对象 / 领域服务
```

client 不得引用领域枚举。需要时，client 使用基础类型或自己定义对外枚举，由 Assembler 负责转换。

### 3.2 逻辑归属

| 逻辑的性质 | 层 | 位置 |
|---|---|---|
| 协议解析、触发参数校验、消息反序列化、构造 Cmd/Query | adapter | 入口 |
| 用例步骤调度、事务边界、何时加锁、事件发布 | app | `*CmdExe` / `*QueryExe` |
| 业务规则、状态流转、计算、校验 | domain | 聚合根 / 实体 / 值对象 / `*DomainService` |
| SQL、缓存、RPC、MQ、三方 API 调用 | infrastructure | `*GatewayImpl` |

**流程分支 if 与规则推演 if**

| 类型 | 示例 | 位置 |
|---|---|---|
| 规则推演 | `if (summary == null \|\| summary.getSales() == null)`<br>`if (order.getStatus() == PAID && user.isVip())` | domain，封装成模型方法，如 `summary.hasValidSales()` |
| 流程分支 | `if (stores.isEmpty()) return;`<br>`if (result.hasMissing()) noticeGateway.send(...)`<br>查询结果不存在时报错 | app |

判断标准：只根据领域层已经算好的布尔值、枚举、集合，或者查询结果是否存在，来决定下一步怎么走，属于流程分支。需要深入对象属性去判断对象是否合规，属于规则推演。

**旁路动作（通知、告警、审计）**
- 决定通知谁、哪些数据异常：由 domain 计算得出。
- 怎样发送：由 app 调用对应的 Gateway 完成。

### 3.3 领域模型：聚合根、实体、值对象、领域服务

#### 3.3.1 对比

| | 聚合根 | 实体 | 值对象 | 领域服务 |
|---|---|---|---|---|
| 本质 | 一致性边界的入口 | 聚合内部有身份的部件 | 描述性的值 | 不属于任何单个对象的规则 |
| 身份 | 所属上下文内唯一的业务 ID | 所属聚合内唯一的 ID | 无 | 无 |
| 相等判断 | 按 ID | 按 ID | 按全部属性 | 不适用 |
| 状态 | 有，可变 | 有，可变 | 有，不可变 | 无 |
| 生命周期 | 独立 | 随聚合根，聚合根删除即失效 | 随持有者 | 不适用 |
| 外部能否直接加载、保存 | 能，通过 Gateway | 不能，只能经由聚合根 | 不能 | 不适用 |
| 可以包含 | 实体、值对象、其他聚合根的 ID | 实体、值对象 | 值对象、基础类型 | 不持有状态 |
| 承载的逻辑 | 涉及整个聚合的规则、状态流转、不变量 | 只涉及自身状态的规则 | 只依赖自身属性的计算和校验 | 多聚合协作、依赖外部上下文的规则 |
| 由依赖注入容器管理 | 否 | 否 | 否 | 是 |
| 能否调用 Gateway | 否 | 否 | 否 | 能 |
| 示例 | Order、Account | OrderItem | Money、Address、DateRange | TransferDomainService、PricingPolicyDomainService |

#### 3.3.2 判定顺序

按顺序回答，遇到第一个能得出结论的问题就停：

```
1. 它是一段规则或行为，而不是一个有状态的对象吗？
   └─ 是 → 规则需要的数据全部在某一个对象内部吗？
            ├─ 是 → 写成该对象的方法（聚合根 / 实体 / 值对象）
            └─ 否（跨多个聚合，或需要外部上下文）→ 领域服务（见 3.4）
2. 在当前上下文中，业务上需要追踪“它还是同一个”吗？（属性全部改变后，业务上仍认为是同一个对象）
   └─ 否 → 值对象
3. 它能脱离其他对象单独存在，并被单独创建、修改、查询吗？
   ├─ 是 → 聚合根
   └─ 否 → 实体，归属于它依附的聚合根
```

- 类型只在当前上下文内判定。同一个现实事物在不同上下文中可以是不同类型，不得沿用其他上下文的结论。
- ID 由判定结果决定：聚合根分配上下文内唯一的业务 ID，实体分配聚合内唯一的 ID，值对象不分配 ID。不得反过来根据有没有 ID、有没有表来判定类型。

#### 3.3.3 聚合边界

- 必须在同一事务内同时成立的不变量，放在同一个聚合内。例如“订单总额等于各订单项金额之和”，所以订单项必须在订单聚合内。
- 允许最终一致的规则，拆到不同聚合，通过领域事件协调。
- 聚合保持小，只包含维护不变量所必需的对象。例如 User 不包含该用户的订单列表。
- 聚合之间只通过 ID 引用。例如 Order 持有 buyerId，不持有 User。
- 一个事务默认只修改一个聚合。只有由领域服务协调的、同一上下文内的强一致场景（如转账）例外。
- 其他上下文的聚合，在本上下文中只能以 ID 或本上下文的值对象形式出现。

#### 3.3.4 容易混淆的情况

| 情况 | 结论 | 原因 |
|---|---|---|
| 订单收货地址有单独的表和主键 | 值对象 | 表和主键只是存储方式；下单后地址是快照，业务上不追踪它的身份 |
| 用户地址簿中的地址 | 实体（属于 User 聚合） | 用户会编辑、删除“某一条”地址，需要追踪身份 |
| 订单项有表、有主键 | 实体 | 不能脱离订单存在，外部不会单独修改它 |
| 订单项中的商品 | productId 加商品快照值对象 | 商品是商品上下文的聚合根；在订单上下文中只引用它的 ID 和下单时的快照 |
| 金额相加、判断日期区间是否重叠 | 值对象方法 | 只依赖值对象自身的属性 |
| 订单取消时校验当前状态 | 聚合根方法 | 所需数据都在聚合内部 |
| 计算订单优惠价（需要商品、会员等级、活动规则） | 策略类领域服务 | 需要外部上下文 |
| 两个账户之间转账 | 领域服务 | 涉及两个聚合，放在任何一方都会破坏封装 |
| 值对象只有字段、没有方法 | 可以；但只依赖它自身属性的计算，必须写成它的方法 | 值对象不是 DTO |

#### 3.3.5 编码约束

**ID**
- 聚合根 ID 在所属上下文的同类聚合中唯一，实体 ID 在所属聚合内唯一，值对象没有 ID。
- 聚合根 ID 在创建时就必须具备，由所属上下文通过 `IdGateway` 生成，不得依赖数据库自增主键。
- 引用其他聚合或其他上下文的 ID，一律使用基础类型（整数或字符串），字段命名为 `<聚合名>Id`，如 `productId`。
- 引用其他上下文的 ID 时，只把它当作引用值：不得解析其结构，不得自行生成，不得赋予新的含义。

**创建与重建**
- 创建：app 从 `IdGateway` 获取 ID，再调用聚合根的创建方法 `create(id, ...)`。创建方法校验不变量，并登记创建事件。
- 创建过程需要组装多个对象、逻辑比较复杂时，使用 domain 中的 `*Factory`。Factory 不调用 Gateway，所需数据全部通过参数传入。
- 重建：由 Convertor 调用聚合根的重建方法 `restore(...)` 还原对象。`restore` 不做业务校验，不登记事件，只供 infrastructure 使用。
- 实体只能由所属聚合根创建和修改。

**相等性**
- 聚合根和实体按 ID 判断相等。Java 示例：`@EqualsAndHashCode(onlyExplicitlyIncluded = true)`，并在 ID 字段上标注 `@EqualsAndHashCode.Include`。
- 值对象按全部属性判断相等，并保持不可变。Java 示例：使用 `@Value`。

### 3.4 领域服务

默认把规则写在聚合根里。按以下三问判断是否需要领域服务：

1. **数据自闭环**：规则所需的数据全部属于某一个对象时，写成该对象的方法，不建领域服务。
2. **多聚合协作**：行为涉及同一上下文内的多个聚合根，放在任何一方都会破坏封装时，建立 `*DomainService` 来协调，例如两个账户之间转账。
3. **外部上下文策略**：规则需要输入外部只读上下文，用于评估、评分或准入判断时，建立策略类领域服务 `*PolicyDomainService`。它的入参是实体加上下文快照，输出是判定结果。

约束：
- 领域服务无状态，依赖通过构造函数传入，由组装层装配。
- 领域服务可以调用本上下文的 Gateway，用于加载协作的聚合或读取外部上下文。
- 领域服务只能通过聚合根的公开方法改变聚合状态。
- 不得创建只转调 Gateway、没有任何规则推演的领域服务。

| | 应用服务 `*CmdExe` | 领域服务 `*DomainService` |
|---|---|---|
| 层 | app | domain |
| 负责 | 流程：这个用例怎样执行完 | 规则：这条业务规则怎样判定 |
| 典型行为 | 事务、加锁、加载与保存聚合、发布事件 | 多聚合规则、策略评估、计算 |

### 3.5 Gateway

**定义与实现**
- 接口定义在 domain 的 `<ctx>/gateway` 下，所有上下文通用的接口定义在 domain 的 `common` 下；实现放在 infrastructure 的对应位置。
- Gateway 是领域层访问一切外部资源的出口，包括数据库、缓存、RPC、MQ、三方 API、ID 生成和分布式锁。

**调用方**

| 调用方 | 能否调用 |
|---|---|
| `*CmdExe` / `*QueryExe` | 可以，这是标准方式 |
| `*DomainService` | 可以，只在协调多个聚合或读取外部上下文时使用 |
| 聚合根、实体、值对象 | 不得调用 |

**方法约定**
- 按 ID 查询：方法名为 `findById`。查询不到时返回“不存在”，不在 Gateway 内产生业务错误，由 app 层决定是否报错。Java 示例：返回 `Optional`，由 app 层调用 `orElseThrow`。
- 保存：方法名为 `save`，保存整个聚合。
- 写操作使用的 Gateway 只返回聚合根。
- 参数和返回值只能是领域层能理解的类型：聚合根、实体、值对象、枚举、基础类型、`*View`、`*Criteria`、`PageResult`。

**外部服务防腐**
- 调用其他微服务或三方 API 时，由 GatewayImpl 调用对方提供的 client 或 SDK，把返回结果转换成本上下文的值对象，并把技术故障转换为技术错误。
- 不得在本工程中手写外部服务的接口定义，一律使用对方提供的 client。

### 3.6 读写通道

- **写通道**：`*CmdExe` → `*Gateway` 加载聚合根 → 聚合根执行业务方法 → `*Gateway.save`。
- **读通道**：`*QueryExe` → `Assembler` 把 Query 转成 `*Criteria` → `*QueryGateway` 返回 `*View` 或 `PageResult<*View>` → `Assembler` 把 View 转成 DTO。
- `*QueryGatewayImpl` 可以对本上下文的表做联表查询，直接组装 View，不经过聚合根。
- `*View` 只读、不可变，不包含业务方法。
- 读通道不得跨上下文联表查询。

### 3.7 跨上下文交互（同一服务内）

- **同步交互只用于读取**：在 app 层调用对方上下文 `*AppService` 的查询方法，参数和返回值使用对方 client 中的 Query 和 DTO。
  - 返回的 DTO 需要参与本上下文的业务规则时，先由本上下文的 Assembler 转换成本上下文的值对象，再传给领域对象。
- **需要对方执行写操作时，通过领域事件**：本上下文发布事件，对方 app 层的 `*EventListener` 订阅处理。监听方可以引用发布方的 `*Event` 类型，因为领域事件是上下文对外公开的契约。
- **不得**：引用对方的聚合根、实体、值对象、Gateway、CmdExe；访问对方的表、DAO/Mapper、DO；跨上下文联表查询；在一个事务中跨上下文写入。
- 跨服务交互按 3.5 的“外部服务防腐”处理。

#### 跨模块数据模型与南北向防腐归属

- **南北向网关与防腐归属（谁消费、谁转换）**：被调方/下层通用模块的入站（北向）契约（`client` / 公开 DTO）只负责表达并输出本模块数据，不得替调用方做业务格式转换，也不得反向引用调用方模型；调用方必须在自己的出站（南向）防腐层（`GatewayImpl` / `Convertor` / `Assembler`）中把下游 DTO 转换成本上下文模型。
- **只依赖公开契约**：跨模块只能依赖对方公开契约（`client` DTO/Query/Cmd 或领域事件），不得深路径引用对方内部模型目录、`infrastructure` 或出站网关实现。
- **共享内核（Shared Kernel）准入边界**：仅当某一基础值对象（如金额、多模态内容分片、通用资源引用）被多个平等上下文高频流转、已超越单一上下文语义时，才可抽入极薄的共享契约包；共享内核只允许放纯不可变数据结构，严禁包含业务逻辑、技术框架或 I/O 依赖，且必须严格控制体积防止膨胀。
- **依赖倒置（SPI + 组装层注入）**：当下层模块确需触发上层或平级能力（如媒体落盘、观测上报）时，只在本层声明最小抽象接口（SPI/Protocol），具体实现统一由组装层注入，严禁在模块内保留指向具体上层模块的默认兜底 import。

### 3.8 领域事件

- 事件类型放在 domain 的 `<ctx>/event` 下，基于 `DomainEvent` 定义。事件不可变，携带聚合根 ID 和必要的业务数据，命名用过去式，如 `OrderPaidEvent`。
- 聚合根具备登记事件和取出事件的能力（`registerEvent` / `pullEvents`），并在业务方法中登记事件。
- app 层在 `save` 之后取出事件，交给 `DomainEventGateway.publish` 发布。
- `DomainEventGatewayImpl` 保证事件在事务提交后才投递。需要可靠投递时，使用本地消息表，由 infrastructure 实现。
- 进程内事件由 app 层的 `*EventListener` 处理。发往其他服务的事件，由 infrastructure 转换成 client 中的 `*Message` 后发送；其他服务通过 adapter 中的 `*Consumer` 接收。
- `*EventListener` 与入口的地位相同，只负责把事件转换成 Cmd，再调用本上下文的 CmdExe。

### 3.9 对象转换

```
client DTO/Cmd/Query ◄── Assembler（app）──► 领域对象 / View / Criteria
                                                  ▲
                                   Convertor（infrastructure）
                                                  ▼
                                   DO / 外部服务的数据结构
```

- `*Assembler` 只在 app 层使用。
- `*Convertor` 只在 infrastructure 内部使用，不得暴露给其他层。

### 3.10 事务、锁、幂等

- 事务：事务边界只声明在 `*CmdExe` 的执行入口上，其他层不得声明事务。Java 示例：`@Transactional(rollbackFor = Exception.class)`。
- 锁：是否加锁、锁定哪个键，由 CmdExe 决定，通过 `LockGateway` 执行，实现放在 infrastructure。获取锁失败时产生业务错误。
- 锁必须包住整个事务：先加锁，再在锁内开启并提交事务，最后释放锁。Java 示例见 4.4。
- 幂等：幂等键的判定属于用例编排，由 CmdExe 通过对应的 Gateway 完成，可以用防重表或 Redis 实现。

### 3.11 参数校验

- 格式校验（非空、长度、范围）以约束声明的形式定义在 client 的 Cmd 和 Query 上。Java 示例：jakarta.validation 注解。
- 校验由 adapter 触发，每种入口（HTTP、RPC、MQ、Job）都要触发。Java 示例：Web 入口用 `@Valid`，其他入口调用 `ValidatorUtil`。
- 业务校验，比如状态是否允许、余额是否足够，由 domain 完成。

### 3.12 错误处理

- 错误只分两类：业务错误（可预期，如余额不足、状态不允许）和技术错误（不可预期，如超时、数据库故障）。
- 错误码按上下文定义在 domain 的 `<ctx>/model/enums/*ErrorCode` 中。
- domain 和 app 层直接产生业务错误，不自行拦截处理。
- infrastructure 层把底层技术故障转换成技术错误。
- 错误采用抛出还是返回的方式，按语言惯例；传递过程中不得丢失错误码。Java 示例：抛出 `BizException` / `SysException`。
- 各入口统一处理：

| 入口 | 处理方式 |
|---|---|
| HTTP | 全局错误处理转换成统一的 JSON 响应 |
| RPC | 统一转换成失败响应（错误码 + 错误信息） |
| MQ | 业务错误记录日志后确认消费，不重试；技术错误触发重试 |
| Job | 记录日志并告警，不中断调度 |

---

## 四、示例（Java）

以下示例只用来说明规则，具体写法以项目现有代码为准。

### 4.1 入口

```java
@RestController
@RequiredArgsConstructor
public class XxxController {
    private final XxxAppService xxxAppService;

    @PostMapping("/xxx")
    public Response doSomething(@Valid @RequestBody XxxCmd cmd) {
        return xxxAppService.doSomething(cmd);
    }
}

@DubboService
@RequiredArgsConstructor
public class XxxRpcServiceImpl implements XxxServiceI {
    private final XxxAppService xxxAppService;

    @Override
    public Response doSomething(XxxCmd cmd) {
        ValidatorUtil.validate(cmd);
        return xxxAppService.doSomething(cmd);
    }
}
```

入口只调用 `*AppService`。`*AppService` 只负责把请求分派给 CmdExe 或 QueryExe，自身不写逻辑。

### 4.2 创建型写用例

```java
@Component
@RequiredArgsConstructor
public class XxxCreateCmdExe {
    private final IdGateway idGateway;
    private final XxxGateway xxxGateway;
    private final DomainEventGateway domainEventGateway;

    @Transactional(rollbackFor = Exception.class)
    public SingleResponse<Long> execute(XxxCreateCmd cmd) {
        Xxx xxx = Xxx.create(idGateway.nextId(), new Money(cmd.getAmountCents()));
        xxxGateway.save(xxx);
        domainEventGateway.publish(xxx.pullEvents());
        return SingleResponse.of(xxx.getId());
    }
}
```

### 4.3 修改型写用例

```java
@Component
@RequiredArgsConstructor
public class XxxUpdateCmdExe {
    private final XxxGateway xxxGateway;
    private final DomainEventGateway domainEventGateway;

    @Transactional(rollbackFor = Exception.class)
    public Response execute(XxxUpdateCmd cmd) {
        // 1. 加载聚合根
        Xxx xxx = xxxGateway.findById(cmd.getXxxId())
                .orElseThrow(() -> new BizException(XxxErrorCode.NOT_FOUND.code(), "xxx 不存在"));
        // 2. 准备外部数据：由 Gateway 或其他上下文 AppService 的查询方法获取，并转换成领域对象（按需）
        // 3. 执行业务行为：规则由聚合根校验
        xxx.doSomething(cmd.getParam());
        // 4. 持久化
        xxxGateway.save(xxx);
        // 5. 发布事件
        domainEventGateway.publish(xxx.pullEvents());
        return Response.buildSuccess();
    }
}
```

### 4.4 需要加锁的写用例

```java
@Component
@RequiredArgsConstructor
public class XxxDeductCmdExe {
    private final LockGateway lockGateway;
    private final TransactionTemplate transactionTemplate;
    private final XxxGateway xxxGateway;
    private final DomainEventGateway domainEventGateway;

    // 锁包住事务：执行方法本身不声明 @Transactional
    public Response execute(XxxDeductCmd cmd) {
        return lockGateway.executeWithLock("xxx:" + cmd.getXxxId(), () ->
                transactionTemplate.execute(status -> {
                    Xxx xxx = xxxGateway.findById(cmd.getXxxId())
                            .orElseThrow(() -> new BizException(XxxErrorCode.NOT_FOUND.code(), "xxx 不存在"));
                    xxx.deduct(new Money(cmd.getAmountCents()));
                    xxxGateway.save(xxx);
                    domainEventGateway.publish(xxx.pullEvents());
                    return Response.buildSuccess();
                }));
    }
}
```

### 4.5 查询用例

```java
@Component
@RequiredArgsConstructor
public class XxxPageQueryExe {
    private final XxxQueryGateway xxxQueryGateway;
    private final XxxAssembler xxxAssembler;

    public PageResponse<XxxDTO> execute(XxxPageQuery query) {
        PageResult<XxxView> page = xxxQueryGateway.page(xxxAssembler.toCriteria(query));
        return PageResponse.of(xxxAssembler.toDTOList(page.getRecords()),
                page.getTotal(), query.getPageSize(), query.getPageIndex());
    }
}
```

### 4.6 聚合根事件能力、聚合根、值对象

```java
public abstract class AggregateRoot {
    private final List<DomainEvent> events = new ArrayList<>();

    protected void registerEvent(DomainEvent event) {
        events.add(event);
    }

    public List<DomainEvent> pullEvents() {
        List<DomainEvent> pulled = new ArrayList<>(events);
        events.clear();
        return pulled;
    }
}

@Getter
@EqualsAndHashCode(onlyExplicitlyIncluded = true, callSuper = false)
public class Xxx extends AggregateRoot {
    @EqualsAndHashCode.Include
    private final Long id;
    private XxxStatus status;
    private Money amount;

    private Xxx(Long id, XxxStatus status, Money amount) {
        this.id = id;
        this.status = status;
        this.amount = amount;
    }

    public static Xxx create(Long id, Money amount) {
        if (!amount.isPositive()) {
            throw new BizException(XxxErrorCode.INVALID_AMOUNT.code(), "金额必须大于 0");
        }
        Xxx xxx = new Xxx(id, XxxStatus.CREATED, amount);
        xxx.registerEvent(new XxxCreatedEvent(id));
        return xxx;
    }

    public static Xxx restore(Long id, XxxStatus status, Money amount) {
        return new Xxx(id, status, amount);
    }

    public void doSomething(String param) {
        if (!status.canDoSomething()) {
            throw new BizException(XxxErrorCode.STATUS_INVALID.code(), "当前状态不允许该操作");
        }
        this.status = XxxStatus.DONE;
        registerEvent(new XxxDoneEvent(id));
    }
}

@Value
public class Money {
    long cents;

    public boolean isPositive() {
        return cents > 0;
    }

    public Money plus(Money other) {
        return new Money(this.cents + other.cents);
    }
}
```

---

## 五、自检清单

- [ ] 层间依赖符合 1.2，没有多余依赖
- [ ] 代码按“层 → 上下文 → 构件类型”组织，并放在 1.3 规定的位置
- [ ] domain 和 client 不依赖技术框架；技术组件只出现在 infrastructure 和 adapter
- [ ] 依赖全部通过构造函数传入
- [ ] 模型类型按 3.3.2 在当前上下文内判定，而不是按有没有表、有没有主键判定
- [ ] 聚合根和实体中没有 Gateway，状态只能通过业务方法修改；值对象不可变
- [ ] 只依赖值对象自身属性的计算写在值对象内
- [ ] 聚合根创建时就有上下文内唯一的业务 ID；重建统一使用 `restore`
- [ ] 聚合之间只通过 ID 引用；一个事务默认只修改一个聚合
- [ ] app 层没有规则推演，只有流程分支
- [ ] 每个写动作对应一个 CmdExe，CmdExe 之间没有互相调用
- [ ] 事务边界只在 CmdExe 上；需要加锁的用例由锁包住事务
- [ ] Gateway 的参数和返回值中没有 DO、外部服务原始数据结构、client 中的类型；查询不到时返回“不存在”，由 app 决定是否报错
- [ ] 读通道走 QueryGateway 和 View；写用例没有用 View 做业务判定
- [ ] 跨上下文同步调用只用于读取；跨上下文写操作通过领域事件，没有在一个事务中跨上下文写入
- [ ] Assembler 只在 app 层使用，Convertor 只在 infrastructure 层使用
- [ ] 没有只做透传的领域服务
- [ ] 格式约束定义在 Cmd/Query 上，并由各类入口触发校验
- [ ] 错误分为业务错误和技术错误，传递中保留错误码；各入口按 3.12 统一处理，没有吞掉错误
- [ ] 跨模块数据转换落在调用方的出站（南向）防腐层或 Assembler，下层通用模块未反向依赖上层模型或替上层做格式转换
- [ ] 仅多上下文高频流转的纯不可变基础值对象才进入共享内核（零业务逻辑与 I/O 依赖）；下层触发上层能力时仅定义最小接口并由组装层注入
