---
name: frontend-architecture-standard
description: 前端代码架构规范，与框架无关，示例使用 React + TypeScript。进行前端代码架构设计，以及新增或修改前端代码时使用，用于确定分层依赖、代码组织、状态归属、逻辑归属、接口调用、跨模块交互、路由权限和错误处理的写法。
---

# 前端代码架构规范

核心原则：组件只负责渲染；数据和操作由 hooks 提供；业务规则写成纯函数放在 model；与后端的交互全部集中在 api。

示例说明：规则与框架无关。文中的 React 写法只用来说明规则，具体写法以项目现有代码为准。各种框架的对应关系：

| 概念 | React 示例 | Vue 对应 |
|---|---|---|
| 用例 hooks | `useXxx` hook | `useXxx` composable |
| 服务端状态 | TanStack Query | TanStack Vue Query |
| 客户端 store | Zustand | Pinia |
| URL 状态 | react-router `useSearchParams` | vue-router `useRoute` / `useRouter` |
| 组件 | `.tsx` | `.vue` 单文件组件 |

---

## 一、分层、依赖与代码组织

### 1.1 顶层分层

| 层 | 定位 | 允许包含 | 不得包含 |
|---|---|---|---|
| `app` | 应用壳 | 启动入口、全局 Provider、路由表与路由守卫、全局客户端状态、全局错误兜底、全局样式 | 业务组件、业务规则、请求函数 |
| `pages` | 路由页面 | 页面组件：读取路由参数、布局、组合模块组件 | 业务规则、请求调用、DTO |
| `modules` | 业务模块 | 按业务划分的模块，内部分层见 1.2 | 与业务无关的通用代码 |
| `shared` | 通用基础 | 请求客户端、通用 UI 组件、工具函数、通用 hooks、环境配置、通用类型 | 任何业务语义（如“订单”“用户”），不得引用 modules、pages、app |

- 模块按业务划分，模块名优先与后端限界上下文名一致，如 `order`、`inventory`。
- 不得在顶层按技术类型组织业务代码，例如把所有业务组件都放进 `src/components`。

### 1.2 模块内部分层

| 目录 | 定位 | 内容 |
|---|---|---|
| `api/` | 与后端交互（防腐层） | 请求函数、DTO 类型、DTO 与模型的转换、query keys |
| `model/` | 业务模型与规则 | 模型类型、业务规则纯函数、枚举与标签映射、表单校验 schema |
| `hooks/` | 用例 | 查询 hook、操作 hook、状态 hook |
| `store/` | 模块客户端状态 | 模块内多个组件共享的客户端状态（按需） |
| `components/` | 业务组件 | 模块的界面组件 |
| `index.ts` | 公开接口 | 模块对外公开的组件、hooks、模型类型、query keys |

没有内容的目录不要创建。

### 1.3 依赖规则

```
app      → pages, modules, shared
pages    → modules（只通过 index）, shared
modules  → shared, 其他模块（只通过 index）
shared   → 无
```

模块内部：

```
components → hooks, model
hooks      → api, model, store
store      → model
api        → model
model      → 无（不依赖框架，不依赖请求）
```

- 除以上依赖外，不得有任何依赖。
- 模块之间不得循环依赖。
- 从模块外部只能引用它的 `index.ts`，不得引用它的内部文件。
- 第三方组件库可以在任何组件中直接使用；项目内复用的二次封装放进 `shared/ui`。

### 1.4 目录结构示例（React）

以下只示意结构，命名以本项目实际情况为准。

```
src/
├── app/
│   ├── main.tsx                     启动入口
│   ├── App.tsx
│   ├── providers/                   QueryClient、全局错误处理、主题
│   ├── router/                      路由表、路由守卫
│   ├── store/                       全局客户端状态（主题、语言、侧边栏）
│   └── styles/                      全局样式、设计变量
├── pages/
│   └── order/
│       ├── OrderListPage.tsx        订单列表页
│       └── OrderDetailPage.tsx      订单详情页
├── modules/
│   ├── order/
│   │   ├── api/
│   │   │   ├── order.api.ts         请求函数、orderKeys
│   │   │   ├── order.dto.ts         后端契约类型
│   │   │   └── order.mapper.ts      DTO 与模型互转
│   │   ├── model/
│   │   │   ├── order.types.ts       模型类型
│   │   │   ├── order.rules.ts       业务规则
│   │   │   ├── order.constants.ts   枚举、标签映射
│   │   │   └── order.schema.ts      表单校验
│   │   ├── hooks/
│   │   │   ├── useOrderPage.ts      查询
│   │   │   ├── useOrderFilter.ts    筛选状态（URL）
│   │   │   └── useCancelOrder.ts    取消订单操作
│   │   ├── components/
│   │   │   ├── OrderTable.tsx
│   │   │   ├── OrderFilterBar.tsx
│   │   │   └── OrderStatusTag.tsx
│   │   └── index.ts
│   └── auth/
│       ├── hooks/useCurrentUser.ts
│       ├── hooks/usePermission.ts
│       ├── components/Permission.tsx
│       └── index.ts
└── shared/
    ├── api/                         request、requestPage、错误类型、Page 类型
    ├── ui/                          通用组件、PageLayout、toast
    ├── lib/                         format 等工具函数
    ├── hooks/                       useDebounce 等通用 hooks
    ├── config/                      环境配置
    └── types/                       通用类型
```

---

## 二、红线

违反任何一条的代码都不得合入。

### 2.1 依赖
- 不得存在 1.3 以外的依赖。
- shared 不得引用 modules、pages、app，也不得出现业务语义。
- 不得引用其他模块的内部文件，模块之间不得循环依赖。

### 2.2 数据
- 只有 `api/` 可以发请求，并且必须通过 `shared/api` 的请求函数发出。组件、hooks、页面不得直接发请求。
- DTO 不得离开 `api/`。请求函数的参数和返回值都使用模型类型。
- 不得把服务端数据复制到 store 中。
- 后端的长整型 ID 一律以字符串传输和保存。

### 2.3 逻辑
- 组件和页面中不得编写业务规则判断（见 3.2）。
- 同一条业务规则只能实现一次，不得在多个组件中重复。
- 前端的业务规则只用于交互展示，不得作为权限或安全的依据。

### 2.4 错误与配置
- 不得吞掉错误，不得写空的 catch。
- 组件中不得用 try-catch 包裹请求，不得判断 HTTP 状态码。
- 环境变量只能在 `shared/config` 中读取，接口地址不得写死。
- 权限判断只能使用权限码，不得按角色名判断。

---

## 三、归属判定

### 3.1 代码写在哪里

按顺序判断，遇到第一个符合的就停：

```
要写一段代码：
├─ 应用启动、全局 Provider、路由表、全局状态、全局错误兜底？ ──► app
├─ 与业务无关、多个模块可复用的组件、工具、hook？ ─────────────► shared
├─ 发请求、定义后端契约类型、DTO 与模型互转？ ─────────────────► modules/<m>/api
├─ 不依赖框架的业务规则、模型类型、枚举、标签映射、表单 schema？ ► modules/<m>/model
├─ 把请求、状态、规则组织成组件可以直接使用的数据或操作？ ──────► modules/<m>/hooks
├─ 模块内多个组件共享的客户端状态？（先按 3.3 判断）─────────────► modules/<m>/store
├─ 渲染业务界面？ ─────────────────────────────────────────────► modules/<m>/components
└─ 一个路由对应的页面：读取路由参数、布局、组合模块组件？ ────────► pages
```

### 3.2 渲染分支与规则判断

| 类型 | 示例 | 位置 |
|---|---|---|
| 规则判断 | `order.status === 1 && !order.locked`<br>`user.level >= 3 && amount > 1000` | model，写成规则函数，如 `canCancel(order)` |
| 渲染分支 | `{canCancel(order) && <Button/>}`<br>`{isLoading ? <Spin/> : <Table/>}`<br>`{list.length === 0 && <Empty/>}` | 组件 |

判断标准：只根据规则函数的结果、加载状态、数据是否为空来决定渲染什么，属于渲染分支。需要深入对象属性、组合多个条件来判断业务上是否成立，属于规则判断。

**前端规则的来源**
- 后端能返回的判定结果（如某项操作是否可用），优先由后端返回，前端不重复实现。
- 后端没有提供时，才在 `model/*.rules.ts` 中实现。
- 后端必须独立校验。前端规则只影响界面展示。

### 3.3 状态归属

按顺序判断，遇到第一个符合的就停：

| 状态 | 示例 | 位置 |
|---|---|---|
| 服务端数据 | 订单列表、订单详情、当前登录用户、权限列表 | 服务端状态库的缓存，通过模块的查询 hook 访问 |
| 刷新或分享链接后需要保留的界面状态 | 筛选条件、分页、当前 Tab | URL，通过模块的状态 hook 读写 |
| 表单正在编辑的值 | 表单输入 | 表单库 |
| 只有一个组件使用的界面状态 | 弹窗开关、展开折叠 | 组件局部状态 |
| 模块内多个组件共享的客户端状态 | 多步向导的进度、批量选中项 | `modules/<m>/store` |
| 全局客户端状态 | 主题、语言、侧边栏折叠 | `app/store` |

- 当前登录用户和权限属于服务端数据，由 auth 模块的查询 hook 提供，不放进全局 store。
- 登录令牌的存储和携带由 `shared/api` 负责。

### 3.4 数据类型

| 类型 | 位置 | 使用范围 | 命名 |
|---|---|---|---|
| DTO | `api/*.dto.ts` | 只在 `api/` 内部 | 与后端 client 契约同名：`*DTO`、`*Cmd`、`*Query` |
| 模型 | `model/*.types.ts` | hooks、组件、页面 | 业务名词：`Order`、`OrderFilter` |
| 表单值 | `model/*.schema.ts`（由 schema 推导） | 表单组件、操作 hook | `*FormValues` |
| Props | 组件文件内 | 组件 | `*Props` |

- 模型保留后端的原始值：金额以分为单位，时间使用后端格式，枚举使用后端的取值。格式化只在展示时进行。
- DTO 和模型之间的转换只在 `api/*.mapper.ts` 中进行。

### 3.5 api：与后端交互

- 模块的 api 只调用对应后端限界上下文的接口。
- 请求一律通过 `shared/api` 发出：`request` 处理普通响应，`requestPage` 处理分页响应。解包响应、转换错误都在 `shared/api` 中统一完成。
- 请求函数的命名：查询用 `fetchXxx`；写操作用 `createXxx`、`updateXxx`、`deleteXxx`，或者直接用业务动词，如 `cancelOrder`。
- 请求函数内部完成 DTO 转换，参数和返回值都使用模型类型。
- query keys 在 `api/` 中按层级定义为 `xxxKeys`，所有缓存读取和刷新都使用它。

### 3.6 hooks：用例

| 类型 | 命名 | 职责 |
|---|---|---|
| 查询 hook | `useXxx`、`useXxxPage`、`useXxxDetail` | 封装服务端状态查询，返回模型类型 |
| 操作 hook | `useCreateXxx`、`useCancelXxx` | 封装写操作；成功后刷新相关缓存，并提示结果 |
| 状态 hook | `useXxxFilter`、`useXxxSelection` | 封装 URL 或 store 状态的读写 |

- 一个业务操作对应一个操作 hook。操作 hook 之间不得互相调用。
- hooks 可以调用 api 函数、model 规则、store。不写界面，也不直接调用请求客户端。
- 操作结果的提示由操作 hook 触发，组件中不重复提示。

### 3.7 组件

| 类型 | 位置 | 规则 |
|---|---|---|
| 业务组件 | `modules/<m>/components` | 可以调用本模块的 hooks，以及其他模块公开的 hooks |
| 通用组件 | `shared/ui` | 只接收 props，不调用业务 hooks，不含业务语义 |
| 页面组件 | `pages` | 读取路由参数、布局、组合模块组件；可以调用模块公开的 hooks，然后向下传递数据 |

- 组件中只能包含：hooks 调用、局部界面状态、把事件转交给 hooks 处理、渲染。
- 组件中不得：发请求、编写业务规则、转换 DTO、读写其他模块的 store。
- 加载中、数据为空、加载失败这三种状态，都要由使用数据的组件处理。
- 一个文件只导出一个组件。组件超过约 200 行时，拆出子组件或 hook。
- 颜色、间距、字号使用设计变量，不得写死数值。

### 3.8 跨模块交互

- 只能通过对方的 `index.ts` 引用，可以使用的内容有：组件、hooks、模型类型、query keys。
- 不得引用对方的 api 函数、store、内部文件。
- 需要对方模块的数据时，调用对方公开的查询 hook。
- 操作完成后需要刷新对方模块的数据时，用对方公开的 query keys 让缓存失效。
- 两个模块出现互相依赖时，把组合关系移到 pages。

### 3.9 路由与权限

- 路由表集中定义在 `app/router`。页面组件按路由懒加载。
- 页面级权限在路由配置中声明权限码，由路由守卫统一拦截。
- 页面内元素的权限，使用 auth 模块公开的 `Permission` 组件或 `usePermission(code)`。
- 路由参数只在页面组件中读取，然后以 props 传给模块组件。筛选、分页这类状态由模块的状态 hook 读写 URL。

### 3.10 表单与校验

- 格式校验（必填、长度、格式）用 schema 定义在 `model/*.schema.ts`，表单值的类型由 schema 推导。
- 提交时调用操作 hook。表单值到 `*Cmd` 的转换由 `api/*.mapper.ts` 完成。
- 业务校验以后端为准。后端返回的业务错误，按 3.11 统一处理；如果需要显示在具体字段上，在操作 hook 中按错误码处理。

### 3.11 错误处理

- 错误分为三类，由 `shared/api` 统一转换：

| 类型 | 来源 | 全局处理 |
|---|---|---|
| 业务错误 `BizError` | 后端返回失败响应（携带 errCode、errMessage）；HTTP 403 | 提示 errMessage |
| 认证错误 `AuthError` | HTTP 401 | 清除登录状态，跳转到登录页 |
| 系统错误 `SysError` | 网络异常、超时、HTTP 5xx | 显示通用提示，并上报 |

- 全局处理放在 `app/providers`，统一挂在服务端状态库的错误回调上。
- 需要按特定错误码做特殊处理时，在操作 hook 中处理，并声明跳过全局处理（`meta: { skipGlobalError: true }`）。
- 渲染错误由 app 的全局错误边界兜底；每个页面都加一层页面级错误边界。

### 3.12 常量、枚举与格式化

- 后端的枚举，在 `model/*.constants.ts` 中定义取值相同的枚举，同时定义标签映射 `XXX_LABEL`。
- 金额、时间、数字的格式化，统一使用 `shared/lib/format`。
- 环境配置只从 `shared/config` 读取。

### 3.13 命名

| 构件 | 命名 | 示例 |
|---|---|---|
| 页面 | `*Page` | `OrderListPage` |
| 组件 | 帕斯卡命名 | `OrderTable` |
| hook | `use*` | `useCancelOrder` |
| 请求函数文件 | `<m>.api.ts` | `order.api.ts` |
| DTO 文件 | `<m>.dto.ts` | `order.dto.ts` |
| 转换文件与函数 | `<m>.mapper.ts`；`toXxx`、`toXxxCmd` | `toOrder` |
| 模型类型文件 | `<m>.types.ts` | `order.types.ts` |
| 规则文件与函数 | `<m>.rules.ts`；`canXxx`、`isXxx`、`calcXxx` | `canCancel` |
| 常量文件 | `<m>.constants.ts` | `ORDER_STATUS_LABEL` |
| 表单 schema | `<m>.schema.ts` | `cancelOrderSchema` |
| store | `<name>.store.ts`；`useXxxStore` | `useOrderWizardStore` |
| query keys | `xxxKeys` | `orderKeys` |

---

## 四、示例（React + TypeScript）

以下示例只用来说明规则，具体写法以项目现有代码为准。

### 4.1 shared/api：请求与错误转换

```ts
export class BizError extends Error {
  constructor(public code: string, message: string) { super(message); }
}
export class AuthError extends Error {}
export class SysError extends Error {}

export interface Page<T> { records: T[]; total: number }

interface Resp<T> { success: boolean; errCode?: string; errMessage?: string; data?: T }
interface PageResp<T> extends Resp<T[]> { totalCount: number }

const http = axios.create({ baseURL: config.apiBaseUrl, timeout: 10000 });

async function send<R extends Resp<unknown>>(options: AxiosRequestConfig): Promise<R> {
  try {
    const res = await http.request<R>(options);
    if (!res.data.success) {
      throw new BizError(res.data.errCode ?? 'UNKNOWN', res.data.errMessage ?? '操作失败');
    }
    return res.data;
  } catch (e) {
    if (e instanceof BizError) throw e;
    if (axios.isAxiosError(e) && e.response?.status === 401) throw new AuthError('登录已失效');
    if (axios.isAxiosError(e) && e.response?.status === 403) throw new BizError('FORBIDDEN', '没有操作权限');
    throw new SysError('系统繁忙，请稍后重试');
  }
}

export async function request<T>(options: AxiosRequestConfig): Promise<T> {
  return (await send<Resp<T>>(options)).data as T;
}

export async function requestPage<T>(options: AxiosRequestConfig): Promise<Page<T>> {
  const res = await send<PageResp<T>>(options);
  return { records: res.data ?? [], total: res.totalCount };
}
```

### 4.2 api：DTO、转换、请求函数

```ts
// order.dto.ts —— 与后端 client 契约同名
export interface OrderDTO { orderId: string; status: number; totalAmountCents: number; createdAt: string; cancellable: boolean }
export interface OrderPageQuery { pageIndex: number; pageSize: number; status?: number }
export interface CancelOrderCmd { orderId: string; reason: string }

// order.mapper.ts
export function toOrder(dto: OrderDTO): Order {
  return {
    id: dto.orderId,
    status: dto.status as OrderStatus,
    totalAmountCents: dto.totalAmountCents,
    createdAt: dto.createdAt,
    cancellable: dto.cancellable,
  };
}

export function toOrderPageQuery(filter: OrderFilter): OrderPageQuery {
  return { pageIndex: filter.pageIndex, pageSize: filter.pageSize, status: filter.status };
}

// order.api.ts
export const orderKeys = {
  all: ['order'] as const,
  page: (filter: OrderFilter) => [...orderKeys.all, 'page', filter] as const,
  detail: (id: string) => [...orderKeys.all, 'detail', id] as const,
};

export async function fetchOrderPage(filter: OrderFilter): Promise<Page<Order>> {
  const page = await requestPage<OrderDTO>({ url: '/orders', method: 'GET', params: toOrderPageQuery(filter) });
  return { ...page, records: page.records.map(toOrder) };
}

export function cancelOrder(orderId: string, reason: string): Promise<void> {
  const cmd: CancelOrderCmd = { orderId, reason };
  return request<void>({ url: `/orders/${orderId}/cancel`, method: 'POST', data: cmd });
}
```

### 4.3 model：类型、常量、规则

```ts
// order.constants.ts
export enum OrderStatus { PENDING_PAY = 1, PAID = 2, SHIPPED = 3, COMPLETED = 4, CLOSED = 5 }

export const ORDER_STATUS_LABEL: Record<OrderStatus, string> = {
  [OrderStatus.PENDING_PAY]: '待支付',
  [OrderStatus.PAID]: '已支付',
  [OrderStatus.SHIPPED]: '已发货',
  [OrderStatus.COMPLETED]: '已完成',
  [OrderStatus.CLOSED]: '已关闭',
};

// order.types.ts
export interface Order { id: string; status: OrderStatus; totalAmountCents: number; createdAt: string; cancellable: boolean }
export interface OrderFilter { status?: OrderStatus; pageIndex: number; pageSize: number }

// order.rules.ts —— 后端已返回 cancellable，直接使用，不重复实现
export function canCancel(order: Order): boolean {
  return order.cancellable;
}

export function isFinished(order: Order): boolean {
  return order.status === OrderStatus.COMPLETED || order.status === OrderStatus.CLOSED;
}
```

### 4.4 hooks：查询、状态、操作

```ts
// useOrderPage.ts
export function useOrderPage(filter: OrderFilter) {
  return useQuery({ queryKey: orderKeys.page(filter), queryFn: () => fetchOrderPage(filter) });
}

// useOrderFilter.ts
export function useOrderFilter() {
  const [params, setParams] = useSearchParams();
  const status = params.get('status');
  const filter: OrderFilter = {
    status: status ? (Number(status) as OrderStatus) : undefined,
    pageIndex: Number(params.get('page') ?? 1),
    pageSize: 20,
  };
  const changeFilter = (next: Partial<OrderFilter>) => {
    const merged = { ...filter, ...next };
    setParams({
      ...(merged.status !== undefined && { status: String(merged.status) }),
      page: String(merged.pageIndex),
    });
  };
  return { filter, changeFilter };
}

// useCancelOrder.ts
export function useCancelOrder() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: ({ orderId, reason }: { orderId: string; reason: string }) => cancelOrder(orderId, reason),
    onSuccess: () => {
      toast.success('订单已取消');
      queryClient.invalidateQueries({ queryKey: orderKeys.all });
    },
  });
}
```

### 4.5 组件、页面、模块公开接口

```tsx
// components/OrderTable.tsx
export function OrderTable() {
  const { filter, changeFilter } = useOrderFilter();
  const { data, isLoading, isError, refetch } = useOrderPage(filter);
  const cancel = useCancelOrder();

  if (isError) return <ErrorState onRetry={refetch} />;

  return (
    <Table
      rowKey="id"
      loading={isLoading}
      dataSource={data?.records}
      locale={{ emptyText: <Empty description="暂无订单" /> }}
      pagination={{ current: filter.pageIndex, pageSize: filter.pageSize, total: data?.total,
                    onChange: (page) => changeFilter({ pageIndex: page }) }}
      columns={[
        { title: '订单号', dataIndex: 'id' },
        { title: '状态', render: (_, o: Order) => <OrderStatusTag status={o.status} /> },
        { title: '金额', render: (_, o: Order) => formatMoney(o.totalAmountCents) },
        { title: '下单时间', render: (_, o: Order) => formatDateTime(o.createdAt) },
        {
          title: '操作',
          render: (_, o: Order) => canCancel(o) && (
            <Permission code="order:cancel">
              <Button loading={cancel.isPending} onClick={() => cancel.mutate({ orderId: o.id, reason: '用户取消' })}>
                取消
              </Button>
            </Permission>
          ),
        },
      ]}
    />
  );
}

// pages/order/OrderListPage.tsx
export default function OrderListPage() {
  return (
    <PageLayout title="订单列表">
      <OrderFilterBar />
      <OrderTable />
    </PageLayout>
  );
}

// modules/order/index.ts
export { OrderTable } from './components/OrderTable';
export { OrderFilterBar } from './components/OrderFilterBar';
export { useOrderPage } from './hooks/useOrderPage';
export { orderKeys } from './api/order.api';
export type { Order } from './model/order.types';
```

---

## 五、自检清单

- [ ] 依赖符合 1.3；shared 中没有业务语义；没有引用其他模块的内部文件，也没有循环依赖
- [ ] 模块按业务划分，命名与后端限界上下文一致；没有按技术类型在顶层组织业务代码
- [ ] 只有 `api/` 发请求，并且都通过 `shared/api` 发出
- [ ] DTO 没有离开 `api/`；请求函数的参数和返回值都是模型类型
- [ ] 长整型 ID 以字符串处理
- [ ] 状态按 3.3 归属；没有把服务端数据复制到 store
- [ ] 组件和页面中没有业务规则判断，只有渲染分支；同一条规则只实现了一次
- [ ] 后端能返回的判定结果没有在前端重复实现
- [ ] 一个业务操作对应一个操作 hook，操作 hook 之间没有互相调用；操作结果的提示在 hook 中触发
- [ ] 组件处理了加载中、数据为空、加载失败三种状态
- [ ] 跨模块只通过 `index.ts` 引用，使用对方公开的 hooks 和 query keys
- [ ] 路由集中在 `app/router`；权限只按权限码判断
- [ ] 表单格式校验定义在 schema 中；表单值到 Cmd 的转换在 mapper 中
- [ ] 错误由 `shared/api` 统一转换、由 `app/providers` 统一处理；组件中没有 try-catch 请求，没有吞掉错误
- [ ] 格式化使用 `shared/lib/format`；环境配置只从 `shared/config` 读取；样式没有写死数值
