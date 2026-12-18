# fastify-task

### 描述

一个 Fastify 插件，用于任务编排、追踪任务执行状态和结果。支持系统自动执行和手动执行两种模式，提供完整的任务生命周期管理

### 安装

```shell
npm i --save @kne/fastify-task
```

### 概述

`@kne/fastify-task` 是一个 Fastify 插件，用于任务编排、执行状态追踪、结果回调、日志记录和统计分析。插件支持 **system 自动执行
** 与 **manual 手动完成** 两种模式，适合处理导出、同步、通知、外部异步回调等后台任务场景。

> **MCP**：除任务列表查询（`GET …/list`）与重试（`POST …/retry`）外，其余 HTTP 接口 schema 带 `'x-mcp-deny': true`，配合 `@kne/fastify-mcp` 不进入 MCP catalog / allowlist。

#### 核心架构与流程

```
创建任务 (services.create)
  ↓
pending（待执行）
  ├→ manual：services.complete → success / failed
  └→ system：cron 触发 runner
        ↓
      checkTimeout（检测 running / waiting 超时任务）
        ↓
      claimPendingTasks（按优先级与 startTime 原子认领）
        ↓
      running（执行中）
        ├→ executor 正常完成 → handler → next task → success
        ├→ executor 调用 next() / 裸 return false → waiting（等外部 callback）
        ├→ executor 异常 → retry / failed
        ├→ 无心跳超过 recoverRunningTaskAfter → 指数退避重试 / 超限 failed（超时）
        └→ waiting → processNext / callbackWithSignature → handler → next task → success / failed
```

| 节点                    | 说明                                                                      |
| ----------------------- | ------------------------------------------------------------------------- |
| `checkTimeout`          | 每次调度前检测 `running` / `waiting` 中已超过任务级 `timeout` 的任务      |
| `claimPendingTasks`     | 使用带状态条件的更新将 `pending` 原子认领为 `running`，避免多实例重复执行 |
| `processSystemTask`     | 执行任务脚本，并根据结果、异常、重试次数和回调状态更新任务                |
| `collectTaskStatistics` | 任务进入终态后采集数量和耗时指标                                          |
| `taskRegistry`          | 维护主项目与插件通过 `append` 注册的任务声明、脚本目录和生命周期钩子      |

> **关键设计**：cron 每次触发 `runner` 时先检测超时任务，再按 **优先级降序 + startTime 升序** 认领待执行系统任务。认领通过条件更新完成，只有仍处于
> `pending` 的任务会被当前实例执行。

#### 核心概念详解

##### 任务状态

| 状态       | 说明         | 可流转到                                          |
| ---------- | ------------ | ------------------------------------------------- |
| `pending`  | 待执行       | `running`、`canceled`                             |
| `running`  | 执行中       | `success`、`failed`、`waiting`、`pending`（重试） |
| `waiting`  | 等待外部回调 | `success`、`failed`                               |
| `success`  | 执行成功     | 终态                                              |
| `failed`   | 执行失败     | `pending`（重试）                                 |
| `canceled` | 已取消       | `pending`（重试）                                 |

##### 执行模式

| 模式     | runnerType | 触发方式                     | 说明                          |
| -------- | ---------- | ---------------------------- | ----------------------------- |
| 系统自动 | `system`   | cron 定时调度 `runner`       | 按优先级和 startTime 自动执行 |
| 手动执行 | `manual`   | 用户通过 `complete` 接口完成 | 任务创建后等待人工操作        |

##### 调度与恢复

| 机制     | 触发时机                    | 说明                                                                             |
| -------- | --------------------------- | -------------------------------------------------------------------------------- |
| 并发上限 | 每次 `runner()` 执行        | 当前 `running` 系统任务数达到 `limit` 时不再认领新任务                           |
| 原子认领 | 查询到候选 `pending` 任务后 | 通过 `id + runnerType + status + startTime` 条件更新为 `running`，认领失败则跳过 |
| 僵死回收 | onReady + 每次 runner       | 无心跳超时默认直接 `failed`；类型可开指数退避重试（默认窗口 1h） |
| 手动重置 | 调用 `services.resetAll()`  | 不传 `staleOnly` 时会将所有 `running` 任务重置为 `pending`                       |

#### 主要特性

| 特性           | 说明                                                               |
| -------------- | ------------------------------------------------------------------ |
| 任务创建与管理 | 支持创建、取消、重试、完成任务                                     |
| 多种执行模式   | system 自动执行 / manual 手动执行                                  |
| 定时任务调度   | 基于 cron 表达式定时执行系统任务                                   |
| 任务状态追踪   | 实时追踪进度、轮询结果                                             |
| 异步回调支持   | 支持 `next` → `processNext`/`callback` 回调链路                    |
| 日志记录       | 任务执行日志，最多保留 100 条                                      |
| 优先级与依赖   | 优先级排序 + 父子任务链式执行                                      |
| 自动重试       | 指数退避重试策略                                                   |
| 超时控制       | 全局执行超时和任务级超时均使用毫秒，超时自动标记 failed            |
| 多实例调度     | 待执行任务通过原子认领进入 running，降低重复执行风险               |
| 插件任务注册   | 插件可通过 `append` 注册自己的任务目录、脚本名、处理函数和错误处理 |
| 链式任务       | 支持通过 `next` 声明后续任务，按当前输出创建下一任务               |
| 统计面板       | 任务统计数据查询 + SSE 实时推送                                    |

#### 使用方法

##### 插件注册与配置

```js
// 基础注册
const fastify = require('fastify')();
fastify.register(require('@kne/fastify-task'), {
  // 可选配置项，参见 api.md 配置项章节
});
```

```js
// 带任务类型处理函数的注册
fastify.register(require('@kne/fastify-task'), {
  task: {
    'export-excel': async ({ task, result, context }) => {
      console.log('导出任务完成:', result);
    },
    'send-email': {
      handler: async ({ task, result }) => {
        // 发送邮件完成后的处理
      },
      errorHandler: async ({ task, error }) => {
        // 可选：当前任务类型自己的错误处理
      },
      // 可选：覆盖全局无心跳僵死回收策略（退避起点 = recoverRunningTaskAfter）
      recoverRunningTaskAfter: 2 * 60 * 60 * 1000,
      recoverRunningMaxRetries: 3
    }
  }
});
```

##### 任务声明与命名空间

任务类型可以由主项目注册时的 `task` 配置声明，也可以由其他插件通过 `append` 动态声明。声明对象支持 `handler`、`errorHandler`、
`next` 以及僵死回收字段（`recoverRunningTaskAfter` / `recoverRunningMaxRetries`），其中 `handler` 可省略；只要任务类型已经声明并存在对应执行脚本，就可以创建和执行任务。

| 声明来源      | 默认命名空间   | 任务名解析规则                                                  |
| ------------- | -------------- | --------------------------------------------------------------- |
| 主项目 `task` | `options.name` | 可直接使用本地任务名，也可使用 `{options.name}.任务名`          |
| 插件 `append` | `append.name`  | 本地任务名只在当前插件内查找，跨插件使用 `{append.name}.任务名` |

> **关键设计**：插件任务不能访问主项目中的任务。插件内的裸任务名只解析到当前插件命名空间，跨插件访问必须使用 `包名.任务名`。

##### 任务脚本开发

在 `dirs` 配置的目录下创建任务脚本，目录结构：

```
libs/tasks/
└── <任务类型>/
    └── <scriptName>.js      # 默认 scriptName 为 'index'
```

**脚本模板：**

```js
module.exports = async (fastify, options, { task, updateProgress, polling, next, log }) => {
  const { input } = task;

  // 更新进度 (0-100)
  await updateProgress(50);

  // 轮询外部服务
  const result = await polling(
    async () => {
      const res = await fetch('external-api');
      return {
        result: 'success | failed | pending',
        data: res.data,
        message: '消息',
        progress: 80
      };
    },
    {
      maxPollTimes: 20,
      pollInterval: 10000
    }
  );

  // 等待外部回调（任务状态变为 waiting）
  await next({
    secret: '签名密钥'
    // 其他上下文数据，回调时可在 context 中获取
  });

  return {
    /* 返回结果 */
  };
};
```

##### executor 辅助方法

| 方法签名                     | 说明                                           |
| ---------------------------- | ---------------------------------------------- |
| `updateProgress(progress)`   | 更新任务进度 (0-100)                           |
| `polling(callback, options)` | 轮询外部服务直到完成                           |
| `next(context)`              | 设置任务为 waiting 状态，返回 `false` 暂停执行 |
| `log({ data, message })`     | 记录任务执行日志                               |

**polling options 参数：**

| 参数名         | 类型   | 默认值  | 说明             |
| -------------- | ------ | ------- | ---------------- |
| `maxPollTimes` | number | `20`    | 最大轮询次数     |
| `pollInterval` | number | `10000` | 轮询间隔（毫秒） |

**polling callback 返回格式：**

| 字段       | 类型   | 说明                                   |
| ---------- | ------ | -------------------------------------- |
| `result`   | string | `'success'` / `'failed'` / `'pending'` |
| `data`     | object | 成功时返回的数据                       |
| `message`  | string | 消息                                   |
| `progress` | number | 当前进度                               |

##### 任务类型处理函数

任务成功后如果配置了 `handler`，会自动调用对应处理函数；未配置时直接进入成功收尾。处理函数接收参数：

| 参数名    | 类型            | 说明                              |
| --------- | --------------- | --------------------------------- |
| `task`    | Task            | 任务实例                          |
| `result`  | object / string | 任务输出结果                      |
| `context` | object          | 任务上下文（`next` 时设置的数据） |

##### 错误处理函数

任务最终失败时优先调用任务声明中的 `errorHandler`；未配置时调用全局 `errorHandler`。如果任务级 `errorHandler` 抛出异常，仍会继续交给全局
`errorHandler` 处理。

| 处理器                     | 触发条件                         | 说明                                     |
| -------------------------- | -------------------------------- | ---------------------------------------- |
| `tasks[type].errorHandler` | 当前任务最终失败                 | 当前任务类型自己的错误处理，优先级最高   |
| `options.errorHandler`     | 未配置任务级处理或任务级处理抛错 | 全局兜底错误处理，不改变任务最终失败状态 |

##### 运行时动态添加

```js
// 插件包通过 append 方法运行时添加任务目录和类型
const result = await fastify.task.services.append({
  name: 'trtcConference',
  dir: '/path/to/tasks',
  scriptName: 'index',
  tasks: {
    'record-video': {
      handler: async ({ task, result }) => {
        // 可选：任务成功后的处理逻辑
      },
      errorHandler: async ({ task, error }) => {
        // 可选：任务失败后的处理逻辑
      },
      next: ['transcode-video', 'analyze-video']
    }
  }
});
// result.dirs  → 实际添加的目录列表
// result.tasks → 实际添加的类型列表
```

`append.scriptName` 只影响本次 append 注册的任务；未配置时固定使用 `index.js`，不会使用主项目注册 task 时的 `options.scriptName`。

##### 链式任务 next

`tasks[type].next` 用于声明当前任务成功后的后续任务，只配置任务名称：

| next 类型 | 下一个任务选择方式                                      |
| --------- | ------------------------------------------------------- |
| string    | 固定创建该任务名对应的下一任务                          |
| array     | 从当前任务 `output.next` 读取下一任务名，并要求在数组中 |

创建下一任务时，`input` 使用当前任务 `output`，`input.name` 沿用当前任务的 `input.name`，`targetType` 固定为 `task`，`targetId` 和
`parentTaskId` 为当前任务 id，`context` 从当前任务深拷贝。

**业务示例：会议录像处理**

会议结束后先执行 `record-video` 获取录像文件。脚本根据录像结果决定下一步：如果需要转码则进入 `transcode-video`，如果录像已经可直接使用则进入
`save-video`。

```js
await fastify.task.services.append({
  name: 'trtcConference',
  dir: path.resolve(__dirname, './libs/tasks'),
  tasks: {
    'record-video': {
      handler: async ({ task, result }) => {
        await fastify.trtcConference.services.saveRecordMeta(result);
      },
      next: ['transcode-video', 'save-video']
    },
    'transcode-video': {
      next: 'save-video'
    },
    'save-video': {
      handler: async ({ result }) => {
        await fastify.trtcConference.services.saveRecordVideo(result);
      }
    }
  }
});
```

`record-video/index.js` 可以通过 `output.next` 指定下一步：

```js
module.exports = async (fastify, options, { task }) => {
  const record = await fastify.trtc.services.checkRecord(task.input);
  return {
    name: task.input.name,
    fileId: record.fileId,
    fileUrl: record.fileUrl,
    next: record.needTranscode ? 'transcode-video' : 'save-video'
  };
};
```

如果 `record.needTranscode` 为 `true`，系统会创建 `transcode-video` 任务；否则创建 `save-video` 任务。下一任务的 `input` 就是上面返回的
`output`，并自动带上当前任务的 `context`。

**业务示例：多级审批**

合同审批需要依次经过部门主管、财务和法务。每一级审批任务只负责处理当前节点，并把审批轨迹写入 `context.approvals`。下一任务创建时会复制当前
`context`，因此后续节点可以看到前面所有审批记录。

```js
await fastify.task.services.append({
  name: 'contractApproval',
  dir: path.resolve(__dirname, './libs/tasks'),
  tasks: {
    'manager-approval': {
      next: 'finance-approval'
    },
    'finance-approval': {
      next: ['legal-approval', 'archive-contract']
    },
    'legal-approval': {
      next: 'archive-contract'
    },
    'archive-contract': {
      handler: async ({ task, context }) => {
        await fastify.contract.services.archive({
          contractId: task.input.contractId,
          approvals: context.approvals
        });
      }
    }
  }
});
```

创建第一个审批任务时写入初始上下文：

```js
await fastify.task.services.create({
  type: 'contractApproval.manager-approval',
  targetType: 'contract',
  targetId: contract.id,
  runnerType: 'system',
  input: {
    name: contract.name,
    contractId: contract.id
  },
  context: {
    requestId: contract.requestId,
    approvals: []
  }
});
```

`manager-approval/index.js` 更新当前任务的 `context`：

```js
module.exports = async (fastify, options, { task }) => {
  const approvals = [
    ...(task.context.approvals || []),
    {
      node: 'manager',
      approver: 'u-manager-1',
      result: 'approved',
      time: new Date().toISOString()
    }
  ];

  await task.update({
    context: {
      ...task.context,
      approvals
    }
  });

  return {
    name: task.input.name,
    contractId: task.input.contractId
  };
};
```

`finance-approval/index.js` 可以根据金额动态决定是否进入法务审批：

```js
module.exports = async (fastify, options, { task }) => {
  const approvals = [
    ...(task.context.approvals || []),
    {
      node: 'finance',
      approver: 'u-finance-1',
      result: 'approved',
      time: new Date().toISOString()
    }
  ];

  await task.update({
    context: {
      ...task.context,
      approvals
    }
  });

  return {
    name: task.input.name,
    contractId: task.input.contractId,
    next: task.input.amount > 100000 ? 'legal-approval' : 'archive-contract'
  };
};
```

在这个流程中，`finance-approval` 会拿到主管审批后复制过来的 `context.approvals`；`legal-approval` 或 `archive-contract`
也会继续拿到财务审批后更新过的 `context`。每次创建下一任务都会深拷贝当前任务完成时的 `context`，不会和上一任务共享同一个对象引用。

##### 签名验证

当任务通过 `next({ secret: '密钥' })` 设置了密钥时，外部回调需提供 HMAC-SHA256 签名。

**签名生成方法：**

```js
const crypto = require('node:crypto');

function generateSignature({ secret, id, data }) {
  const dataStr = typeof data === 'string' ? data : JSON.stringify(data);
  const dataToSign = `${id}|${dataStr}`;
  const hmac = crypto.createHmac('sha256', secret);
  hmac.update(dataToSign);
  return hmac.digest('hex');
}
```

**各接口签名数据格式：**

| 接口                    | data 格式                        |
| ----------------------- | -------------------------------- |
| `processNext`           | `result` 字符串（JSON 格式结果） |
| `logWithSignature`      | `{ data, message }` 对象         |
| `callbackWithSignature` | `{ code, data, message }` 对象   |

```js
// processNext 签名
const result = JSON.stringify({ code: 0, data: { output: 'done' } });
const signature = generateSignature({ secret: 'your-secret', id: 'task-1', data: result });

// callbackWithSignature 签名
const signature = generateSignature({
  secret: 'your-secret',
  id: 'task-1',
  data: { code: 0, data: { result: 'done' }, message: '成功' }
});
```

> **关键设计**：未设置 `context.secret` 时签名验证自动跳过，不阻塞无密钥任务的回调。

##### 插件依赖

| 依赖                      | 说明           |
| ------------------------- | -------------- |
| `fastify-cron`            | 定时任务支持   |
| `@kne/fastify-namespace`  | 命名空间模块化 |
| `@kne/fastify-statistics` | 统计数据采集   |
| `fastify-sequelize`       | 数据库模型支持 |


### 示例

### API

#### 配置项

| 属性名                       | 类型          | 必填 | 默认值           | 说明                                                                                                       |
| ---------------------------- | ------------- | ---- | ---------------- | ---------------------------------------------------------------------------------------------------------- |
| `dbTableNamePrefix`          | string        | 否   | `'t_'`           | 数据库表名前缀                                                                                             |
| `prefix`                     | string        | 否   | `'/api/task'`    | API 路由前缀                                                                                               |
| `name`                       | string        | 否   | `'task'`         | 插件命名空间名称                                                                                           |
| `limit`                      | number        | 否   | `10`             | 系统任务并发执行上限                                                                                       |
| `dir`                        | string        | 否   | `'libs/tasks'`   | 任务脚本目录（向后兼容，优先级高于 dirs）                                                                  |
| `dirs`                       | array         | 否   | `null`           | 任务脚本目录列表，运行时可通过 `append` 动态添加                                                           |
| `cronTime`                   | string        | 否   | `'*/10 * * * *'` | 定时任务 Cron 表达式                                                                                       |
| `scriptName`                 | string        | 否   | `'index'`        | 默认任务脚本名称                                                                                           |
| `maxPollTimes`               | number        | 否   | `20`             | 最大轮询次数                                                                                               |
| `pollInterval`               | number        | 否   | `10000`          | 轮询间隔（毫秒）                                                                                           |
| `taskTimeout`                | number        | 否   | `1800000`        | 任务执行超时时间（毫秒），0 表示不超时                                                                     |
| `recoverRunningTaskAfter`    | number / null | 否   | `null`           | 僵死 running 无心跳窗口（毫秒，看 `updatedAt`）；未传默认 **1 小时**；同时作为指数退避起点。类型声明可覆盖 |
| `recoverRunningMaxRetries`   | number        | 否   | `0`              | 无心跳回收最大重试次数（与任务 `retryCount` 共用）；全局默认 **0=不重试直接 failed**。类型可覆盖 |
| `recoverRunningTasksOnStart` | boolean       | 否   | `true`           | 启动/周期 runner 是否处理陈旧 running 任务                                                                   |
| `retryBaseDelay`             | number        | 否   | `5000`           | 重试基础延迟（毫秒），实际延迟 = `retryBaseDelay * 2^(retryCount-1)`                                       |
| `errorHandler`               | function      | 否   | -                | 全局错误处理函数，任务级 `errorHandler` 未配置或抛错时调用                                                 |
| `cancelHandler`              | function      | 否   | -                | 全局取消处理函数，任务级 `cancelHandler` 未配置时调用，任务被取消后触发                                    |
| `getUserModel`               | function      | 否   | -                | 获取用户 Model 的函数                                                                                      |
| `getAuthenticate`            | function      | 否   | -                | 获取认证中间件的函数                                                                                       |
| `task`                       | object        | 否   | `{}`             | 主项目任务声明，支持 `{ [type]: handler }` 或 `{ [type]: { handler, errorHandler, cancelHandler, next } }` |

> **关键设计**：`dirs` 初始化逻辑 — 优先使用用户传入的 `dirs`，否则以 `dir` 为默认值；若 `dirs` 中不包含 `dir`，则将 `dir`
> 插入 `dirs` 首位，保证向后兼容。

> **关键设计**：按 `updatedAt` 心跳判定僵死 `running`（执行中 polling / heartbeat 会刷新）；活任务不会因 `startedAt` 过久被误杀。无心跳超过窗口后 **指数退避** 重入 `pending`：延迟 = `recoverRunningTaskAfter * 2^(retryCount-1)`（无时间封顶），计入 `retryCount`；超过 `recoverRunningMaxRetries` 则 `failed`（超时）。窗口与最大重试次数可在类型声明覆盖。脚本 `return false` 且未调用 `next()` 时落到 `waiting`。与任务实例字段 `timeout`（按 `startedAt` 总时长）相互独立。

#### HTTP 接口

##### POST `{prefix}/create`

创建任务，需 `write` 权限。

| 参数名       | 类型   | 必填 | 默认值    | 说明                                         |
| ------------ | ------ | ---- | --------- | -------------------------------------------- |
| type         | string | 是   | -         | 任务类型，必须已在主项目或 `append` 中声明   |
| targetId     | string | 是   | -         | 目标对象ID                                   |
| targetType   | string | 是   | -         | 目标对象类型                                 |
| input        | object | 否   | -         | 输入数据                                     |
| runnerType   | string | 否   | -         | 执行者类型：`manual` / `system`              |
| delay        | number | 否   | `0`       | 延迟执行秒数                                 |
| scriptName   | string | 否   | -         | 任务脚本名称                                 |
| priority     | number | 否   | `0`       | 优先级，数值越大越优先                       |
| parentTaskId | string | 否   | -         | 父任务ID，用于任务依赖                       |
| maxRetries   | number | 否   | `0`       | 最大自动重试次数                             |
| timeout      | number | 否   | `3600000` | 任务超时时间（毫秒），0 表示不超时           |
| context      | object | 否   | `{}`      | 初始上下文，用于回调签名、日志或链式任务传递 |

返回值：

```json
{
  "id": "task-1"
}
```

##### GET `{prefix}/list`

获取任务列表，需 `read` 权限。

| 参数名                       | 类型   | 必填 | 默认值 | 说明                                                             |
| ---------------------------- | ------ | ---- | ------ | ---------------------------------------------------------------- |
| perPage                      | number | 否   | `20`   | 每页数量                                                         |
| currentPage                  | number | 否   | `1`    | 当前页码                                                         |
| filter.id                    | string | 否   | -      | 任务ID                                                           |
| filter.targetId              | string | 否   | -      | 目标对象ID                                                       |
| filter.type                  | string | 否   | -      | 任务类型                                                         |
| filter.status                | string | 否   | -      | 任务状态                                                         |
| filter.runnerType            | string | 否   | -      | 执行者类型                                                       |
| filter.createdAt.startTime   | string | 否   | -      | 创建时间起始                                                     |
| filter.createdAt.endTime     | string | 否   | -      | 创建时间结束                                                     |
| filter.completedAt.startTime | string | 否   | -      | 完成时间起始                                                     |
| filter.completedAt.endTime   | string | 否   | -      | 完成时间结束                                                     |
| sort                         | object | 否   | -      | 排序规则（支持 `completedAt`、`updatedAt` 等字段，`ASC`/`DESC`） |

返回值：

```json
{
  "pageData": [],
  "totalCount": 0
}
```

##### POST `{prefix}/complete`

手动完成任务，需 `write` 权限。

| 参数名 | 类型   | 必填 | 说明                           |
| ------ | ------ | ---- | ------------------------------ |
| id     | string | 是   | 任务ID                         |
| status | string | 是   | 完成状态：`success` / `failed` |
| error  | string | 否   | 错误信息                       |
| msg    | string | 否   | 消息                           |
| output | object | 否   | 输出数据                       |

返回空对象：

```json
{}
```

##### POST `{prefix}/cancel`

取消任务，需 `write` 权限。支持单个取消（`id`）或批量取消（`targetId` + `targetType` + `type`）。只有 `pending` / `running` 的任务会被取消，每个被取消的任务会触发一次 `cancelHandler`（见「取消处理」）。

| 参数名     | 类型   | 必填 | 说明                                                  |
| ---------- | ------ | ---- | ----------------------------------------------------- |
| id         | string | 否   | 任务ID（单个取消）                                    |
| targetId   | string | 否   | 目标对象ID（批量取消，需配合 `targetType` 和 `type`） |
| targetType | string | 否   | 目标对象类型（批量取消）                              |
| type       | string | 否   | 任务类型（批量取消）                                  |

返回空对象：

```json
{}
```

##### POST `{prefix}/retry`

重试任务，需 `write` 权限。仅允许重试 `failed` 或 `canceled` 状态的任务。

| 参数名  | 类型   | 必填 | 说明       |
| ------- | ------ | ---- | ---------- |
| id      | string | 否   | 单个任务ID |
| taskIds | array  | 否   | 任务ID数组 |

返回空对象：

```json
{}
```

##### POST `{prefix}/next`

处理等待回调的任务，无需认证。当任务设置了 `context.secret` 时需提供签名。

| 参数名    | 类型   | 必填 | 说明                                               |
| --------- | ------ | ---- | -------------------------------------------------- |
| id        | string | 是   | 任务ID                                             |
| signature | string | 否   | HMAC-SHA256 签名（当 `context.secret` 存在时必填） |
| result    | string | 是   | JSON 格式结果字符串                                |

成功处理时返回空对象：

```json
{}
```

##### POST `{prefix}/log`

记录任务日志，无需认证。当任务设置了 `context.secret` 时需提供签名。

| 参数名    | 类型   | 必填 | 说明                                               |
| --------- | ------ | ---- | -------------------------------------------------- |
| id        | string | 否   | 任务ID（body）                                     |
| taskId    | string | 否   | 任务ID（query，替代 body 中的 `id`）               |
| data      | object | 否   | 日志数据                                           |
| message   | string | 否   | 日志消息                                           |
| signature | string | 否   | HMAC-SHA256 签名（当 `context.secret` 存在时必填） |

返回更新后的 Task 实例：

```json
{
  "id": "task-1",
  "options": {
    "logs": []
  }
}
```

##### POST `{prefix}/callback`

任务回调，无需认证。当任务设置了 `context.secret` 时需提供签名。同一个接口既用于上报最终结果，也用于上报中间进度（见「回调进度上报」）。

| 参数名    | 类型   | 必填 | 说明                                                |
| --------- | ------ | ---- | --------------------------------------------------- |
| id        | string | 否   | 任务ID（body）                                      |
| taskId    | string | 否   | 任务ID（query，替代 body 中的 `id`）                |
| code      | number | 是   | 状态码，0 为成功                                    |
| data      | object | 否   | 回调数据                                            |
| message   | string | 否   | 回调消息                                            |
| progress  | number | 否   | 任务进度 0-100；`code` 为 0 且小于 100 时仅上报进度 |
| signature | string | 否   | HMAC-SHA256 签名（当 `context.secret` 存在时必填）  |

> `code` 必填，缺失时接口返回 400，任务状态不变（此前缺失会被当作失败回调）。

> 任务已结束（`success` / `failed` / `canceled`）后拒绝回调：接口返回 `409`（`任务已结束，不再接受回调`），不记日志、不改任务状态、不触发任何处理器。外部服务的中间消息请带 `progress`（小于 100），否则 `code` 为 0 的回调会被当作最终成功，之后的回调都会被拒绝。

成功处理时返回空对象：

```json
{}
```

##### GET `{prefix}/statistics`

获取任务统计概览，需 `statistics` 权限。

| 参数名     | 类型   | 必填 | 默认值     | 说明                                |
| ---------- | ------ | ---- | ---------- | ----------------------------------- |
| range      | string | 否   | `'7d'`     | 时间范围：`7d` / `1m` / `3m` / `1y` |
| timezone   | string | 否   | 服务器时区 | 时区，如 `Asia/Shanghai`            |
| type       | string | 否   | -          | 按任务类型筛选                      |
| runnerType | string | 否   | -          | 按执行方式筛选 `manual` / `system`  |

返回值：

```json
{
  "range": "7d",
  "rangeLabel": "近7天",
  "granularity": "day",
  "startTime": "2026-05-23T16:00:00.000Z",
  "endTime": "2026-05-29T12:00:00.000Z",
  "buckets": [{ "key": "2026-05-24", "start": "2026-05-23T16:00:00.000Z", "end": "2026-05-24T16:00:00.000Z" }],
  "totalTasks": 0,
  "byStatus": {},
  "byType": {},
  "byRunnerType": {},
  "recentTrend": [],
  "recentTrendByStatus": [],
  "recentTrendByType": [],
  "durationTrend": [],
  "duration": {},
  "hourlyTrend": [],
  "hourlyCompletionTrend": []
}
```

趋势按 `granularity` 分桶，每个桶单独查询，`recentTrend` / `recentTrendByStatus` 覆盖全部桶（无数据补 0），`date` 为桶 key：

| range | granularity | 桶数 | 桶 key 格式          |
| ----- | ----------- | ---- | -------------------- |
| `7d`  | `day`       | 7    | `YYYY-MM-DD`         |
| `1m`  | `day`       | 30   | `YYYY-MM-DD`         |
| `3m`  | `week`      | 13   | `YYYY-MM-DD`（周一） |
| `1y`  | `month`     | 12   | `YYYY-MM`            |

`duration` 为范围内耗时汇总（平均等待 / 执行 / 总耗时，毫秒），含 `byType`、`byRunnerType`、`byTypeByRunnerType` 拆分。

##### GET `{prefix}/statistics/sse`

SSE 实时推送任务统计数据，需 `statistics` 权限。

| 参数名     | 类型   | 必填 | 默认值     | 说明                          |
| ---------- | ------ | ---- | ---------- | ----------------------------- |
| range      | string | 否   | `'7d'`     | 时间范围                      |
| timezone   | string | 否   | 服务器时区 | 时区                          |
| type       | string | 否   | -          | 按任务类型筛选                |
| runnerType | string | 否   | -          | 按执行方式筛选                |
| interval   | number | 否   | `5`        | 推送间隔时间（秒），最小 1 秒 |

#### 程序化 API

通过 `fastify.task.services` 访问。

##### 任务管理

| 方法签名                                                                                                                                                       | 说明                                          |
| -------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------- |
| `services.create({ userId, input, type, targetId, targetType, runnerType, delay, scriptName, priority, parentTaskId, maxRetries, timeout, context, options })` | 创建任务，返回 Task 实例                      |
| `services.detail({ id })`                                                                                                                                      | 获取任务详情，返回 Task 实例                  |
| `services.list({ filter, perPage, currentPage, sort })`                                                                                                        | 获取任务列表，返回 `{ pageData, totalCount }` |
| `services.complete({ id, userId, status, output, error })`                                                                                                     | 手动完成任务                                  |
| `services.cancel({ id, targetId, targetType, type })`                                                                                                          | 取消任务，支持单个或批量                      |
| `services.retry({ id, taskIds })`                                                                                                                              | 重试任务，仅允许 `failed`/`canceled` 状态     |
| `services.waitingComplete({ id, pollInterval, maxPollTimes })`                                                                                                 | 等待任务完成（轮询），返回任务输出数据        |

**services.create 参数：**

| 参数名       | 类型   | 必填 | 默认值    | 说明             |
| ------------ | ------ | ---- | --------- | ---------------- |
| userId       | string | 否   | -         | 用户ID           |
| input        | object | 否   | -         | 输入数据         |
| type         | string | 是   | -         | 任务类型         |
| targetId     | string | 是   | -         | 目标对象ID       |
| targetType   | string | 是   | -         | 目标对象类型     |
| runnerType   | string | 否   | -         | 执行者类型       |
| delay        | number | 否   | `0`       | 延迟执行秒数     |
| scriptName   | string | 否   | -         | 脚本名称         |
| priority     | number | 否   | `0`       | 优先级           |
| parentTaskId | string | 否   | -         | 父任务ID         |
| maxRetries   | number | 否   | `0`       | 最大重试次数     |
| timeout      | number | 否   | `3600000` | 超时时间（毫秒） |
| context      | object | 否   | `{}`      | 初始上下文       |
| options      | object | 否   | -         | 扩展选项         |

**services.waitingComplete 参数：**

| 参数名       | 类型   | 必填 | 默认值 | 说明             |
| ------------ | ------ | ---- | ------ | ---------------- |
| id           | string | 是   | -      | 任务ID           |
| pollInterval | number | 否   | `1000` | 轮询间隔（毫秒） |
| maxPollTimes | number | 否   | `20`   | 最大轮询次数     |

##### 回调与日志

| 方法签名                                                                           | 说明                                        |
| ---------------------------------------------------------------------------------- | ------------------------------------------- |
| `services.processNext({ id, signature, result })`                                  | 处理等待回调的任务，需签名验证              |
| `services.callback({ id, code, data, message, progress })`                         | 任务回调（内部调用，无需签名）              |
| `services.callbackWithSignature({ id, code, data, message, progress, signature })` | 任务回调（外部调用，需签名验证）            |
| `services.log({ id, taskId, data, message })`                                      | 记录日志（内部调用，无需签名），最多 100 条 |
| `services.logWithSignature({ id, taskId, data, message, signature })`              | 记录日志（外部调用，需签名验证）            |

##### 系统调度

| 方法签名                                                            | 说明                                                                |
| ------------------------------------------------------------------- | ------------------------------------------------------------------- |
| `services.runner()`                                                 | 执行系统任务，由 cron 定时调用                                      |
| `services.claimPendingTasks(limit)`                                 | 按优先级和开始时间认领待执行系统任务，返回已认领任务列表            |
| `services.processSystemTask(task, opts)`                            | 执行系统任务；`opts.claimed` 为 `true` 时跳过重复置为 running       |
| `services.resetAll({ staleOnly, before })`                          | 重置 running 任务为 pending；`staleOnly` 为 `true` 时只恢复陈旧任务 |
| `services.append({ name, dir, dirs, scriptName, tasks, override })` | 运行时动态添加任务声明，返回 `{ dirs, tasks, skippedTasks }`        |

**services.append 参数：**

| 参数名     | 类型    | 必填 | 默认值         | 说明                                                            |
| ---------- | ------- | ---- | -------------- | --------------------------------------------------------------- |
| name       | string  | 否   | `options.name` | 本次 append 注册的任务命名空间，插件包通常传自身 `options.name` |
| dir        | string  | 否   | -              | 任务脚本目录，等价于单项 `dirs`                                 |
| dirs       | array   | 否   | -              | 任务脚本目录列表                                                |
| scriptName | string  | 否   | `'index'`      | 本次 append 注册任务的默认脚本名                                |
| tasks      | object  | 否   | -              | 任务声明映射，支持函数简写或对象配置                            |
| override   | boolean | 否   | `false`        | 是否覆盖已存在的同名任务声明                                    |

**tasks[type] 对象配置：**

| 属性名       | 类型           | 必填 | 默认值 | 说明                                                          |
| ------------ | -------------- | ---- | ------ | ------------------------------------------------------------- |
| handler      | function       | 否   | -      | 任务成功后的处理函数                                          |
| errorHandler | function       | 否   | -      | 当前任务类型自己的错误处理函数                                |
| next         | string / array | 否   | -      | 成功后创建的下一任务；数组模式从 `output.next` 中选择下一任务 |

> **关键设计**：`append.scriptName` 只影响本次 append 注册的任务。未传时固定使用 `index.js`，不会使用主项目注册 task 时的
> `options.scriptName`。

##### 统计查询

| 方法签名                                                                         | 说明                 |
| -------------------------------------------------------------------------------- | -------------------- |
| `services.queryStatistics({ range, timezone, type, runnerType })`                | 查询任务统计数据     |
| `services.sseStatistics({ range, timezone, type, runnerType, interval }, reply)` | SSE 实时推送统计数据 |

**services.queryStatistics 参数：**

| 参数名     | 类型   | 必填 | 默认值     | 说明                                |
| ---------- | ------ | ---- | ---------- | ----------------------------------- |
| range      | string | 否   | `'7d'`     | 时间范围：`7d` / `1m` / `3m` / `1y` |
| timezone   | string | 否   | 服务器时区 | 时区                                |
| type       | string | 否   | -          | 按任务类型筛选                      |
| runnerType | string | 否   | -          | 按执行方式筛选                      |

**services.sseStatistics 参数：**

| 参数名     | 类型   | 必填 | 默认值     | 说明                             |
| ---------- | ------ | ---- | ---------- | -------------------------------- |
| range      | string | 否   | `'7d'`     | 时间范围                         |
| timezone   | string | 否   | 服务器时区 | 时区                             |
| type       | string | 否   | -          | 按任务类型筛选                   |
| runnerType | string | 否   | -          | 按执行方式筛选                   |
| interval   | number | 否   | `5`        | 推送间隔（秒）                   |
| reply      | object | 是   | -          | Fastify reply 对象（第二个参数） |

#### 数据模型

##### Task

| 属性名          | 类型            | 说明                                                                                            |
| --------------- | --------------- | ----------------------------------------------------------------------------------------------- |
| type            | string          | 任务类型                                                                                        |
| scriptName      | string          | 任务脚本名称                                                                                    |
| targetId        | string          | 任务目标对象ID                                                                                  |
| targetType      | string          | 任务目标对象类型                                                                                |
| runnerType      | string          | 执行者类型：`manual` / `system`，默认 `manual`                                                  |
| priority        | number          | 任务优先级，数值越大越优先，默认 0                                                              |
| parentTaskId    | string          | 父任务ID，用于任务依赖                                                                          |
| retryCount      | number          | 已重试次数，默认 0                                                                              |
| maxRetries      | number          | 最大重试次数，0 表示不自动重试                                                                  |
| timeout         | number          | 任务超时时间（毫秒），0 表示不超时，默认 3600000                                                |
| startTime       | Date            | 任务最早执行时间                                                                                |
| startedAt       | Date            | 任务实际开始执行时间                                                                            |
| completedAt     | Date            | 任务完成时间                                                                                    |
| completedUserId | string          | 完成任务的用户ID                                                                                |
| input           | object          | 输入数据                                                                                        |
| output          | object          | 输出数据                                                                                        |
| error           | string / object | 错误信息                                                                                        |
| status          | string          | 任务状态：`pending` / `running` / `waiting` / `success` / `failed` / `canceled`，默认 `pending` |
| context         | object          | 上下文信息                                                                                      |
| pollResults     | array           | 轮询执行结果                                                                                    |
| pollCount       | number          | 轮询次数，默认 0                                                                                |
| progress        | number          | 任务进度 (0-100)，默认 0                                                                        |
| msg             | string          | 任务消息                                                                                        |
| options         | object          | 任务扩展选项（含 `logs` 日志数组）                                                              |

**关联关系：**

| 关联           | 外键              | 说明                          |
| -------------- | ----------------- | ----------------------------- |
| belongsTo User | `userId`          | 创建人，`as: 'createdUser'`   |
| belongsTo User | `completedUserId` | 完成人，`as: 'completedUser'` |
| belongsTo Task | `parentTaskId`    | 父任务，`as: 'parentTask'`    |

**索引：**

| 索引字段                       |
| ------------------------------ |
| `created_at`                   |
| `status`                       |
| `type`                         |
| `runner_type`                  |
| `type, status`                 |
| `runner_type, status`          |
| `target_id, target_type, type` |
| `parent_task_id`               |
| `priority`                     |

#### 机制说明

##### 任务声明与命名空间

任务类型由 task registry 统一维护。主项目注册 task 插件时可以通过 `task` 直接声明任务，插件包可以通过 `services.append` 声明自己的任务。

| 来源             | 命名空间       | 可访问任务范围                                                       |
| ---------------- | -------------- | -------------------------------------------------------------------- |
| 主项目 `task`    | `options.name` | 主项目任务、插件任务；插件任务需使用 `{append.name}.任务名`          |
| 插件 `append`    | `append.name`  | 当前插件任务、其他插件任务；不能访问主项目任务                       |
| `create({type})` | 根据任务名解析 | 无点号时优先主项目任务；跨插件或指定命名空间时使用 `命名空间.任务名` |

`append` 注册的任务可以没有 `handler`，只要存在对应执行脚本即可执行。主项目原有的 `{ [type]: handler }` 写法仍然兼容。

> **关键设计**：插件内的裸任务名只在当前插件命名空间内解析；跨插件访问必须使用 `包名.任务名`。插件任务不允许访问主项目任务。

##### 成功与错误处理

任务执行成功后会先调用当前任务声明的 `handler`，再创建 `next` 任务，最后将当前任务更新为 `success` 并采集统计数据。

| 阶段    | 行为                                                 |
| ------- | ---------------------------------------------------- |
| handler | 如果声明了 `handler`，等待它执行完成；未声明则跳过   |
| next    | 如果声明了 `next`，解析并创建下一任务                |
| success | 更新 `status/output/progress/completedAt` 并采集统计 |

任务最终失败时会触发错误处理：

| 处理器                     | 触发时机                                         |
| -------------------------- | ------------------------------------------------ |
| `tasks[type].errorHandler` | 当前任务最终失败时优先调用                       |
| `options.errorHandler`     | 未配置任务级错误处理，或任务级错误处理抛错时调用 |

> **关键设计**：自动重试期间不会触发最终错误处理；只有任务最终进入 `failed` 状态时才调用错误处理函数。

##### 取消处理

`cancel` 把任务置为 `canceled` 后，会通知任务声明的取消处理器，方便业务把自己的状态（如关联的业务记录）同步为已取消。

| 处理器                      | 触发时机                     |
| --------------------------- | ---------------------------- |
| `tasks[type].cancelHandler` | 任务被取消后优先调用         |
| `options.cancelHandler`     | 未配置任务级取消处理器时调用 |

处理器参数为 `{ task, context }`，其中 `task.status` 已是 `canceled`。

```js
fastify.register(fastifyTask, {
  task: {
    Readiness: {
      handler: onSuccess,
      errorHandler: onFailed,
      // 任务被取消后，把关联的业务数据同步为已取消
      cancelHandler: async ({ task }) => {
        await markCanceled(task.context.runId);
      }
    }
  }
});
```

> **关键设计**：只有本次 `cancel` 真正完成 `pending` / `running` → `canceled` 的任务才会触发处理器，已结束的任务不会重复通知；批量取消按任务逐个触发。取消已经生效，处理器抛错只记录日志，不会让 `cancel` 失败。

##### 回调进度上报

外部服务使用同一个 `{prefix}/callback` 接口上报进度和最终结果，由 `code` 与 `progress` 的组合决定含义：

| `code` | `progress`   | 含义                                                            |
| ------ | ------------ | --------------------------------------------------------------- |
| `0`    | `0` ~ `<100` | 进度上报：更新任务 `progress`，记一条日志，任务保持原状态不结束 |
| `0`    | 不传 / `100` | 最终成功：与原行为一致，任务置为 `success` 并触发 `handler`     |
| 非 `0` | 任意         | 最终失败：任务置为 `failed`（`message` 作为错误）并触发错误处理 |

```js
// 上报进度（任务继续保持 running）
await fetch(`${origin}/api/task/callback?taskId=${taskId}`, {
  method: 'POST',
  headers: { 'content-type': 'application/json' },
  body: JSON.stringify({ code: 0, progress: 40, message: '解析简历中' })
});

// 上报最终结果（不带 progress，行为与之前一致）
await fetch(`${origin}/api/task/callback?taskId=${taskId}`, {
  method: 'POST',
  headers: { 'content-type': 'application/json' },
  body: JSON.stringify({ code: 0, data: { score: 90 } })
});
```

> **关键设计**：进度上报只对 `pending` / `running` / `waiting` 的任务生效，任务已结束（含已取消）时静默忽略，不写日志；`progress` 会四舍五入为整数，超出 0-100 时接口返回 400。进度上报不会触发 `handler`、`next` 与错误处理。

##### next 链式任务

`tasks[type].next` 只声明下一任务名称，不声明下一任务的执行参数。

| next 配置 | 解析规则                                                  |
| --------- | --------------------------------------------------------- |
| string    | 固定使用该任务名作为下一任务                              |
| array     | 从当前任务 `output.next` 读取任务名，并要求它包含在数组中 |

下一任务创建规则：

| 字段           | 取值                                                           |
| -------------- | -------------------------------------------------------------- |
| `type`         | 解析后的下一任务声明类型                                       |
| `input`        | 当前任务 `output`，并将 `input.name` 设为当前任务 `input.name` |
| `targetType`   | 固定为 `task`                                                  |
| `targetId`     | 当前任务 id                                                    |
| `parentTaskId` | 当前任务 id                                                    |
| `context`      | 当前任务 `context` 的深拷贝                                    |
| `runnerType`   | 当前任务 `runnerType`                                          |

如果 `next` 是数组且 `output.next` 缺失，或 `output.next` 不在允许列表中，当前任务会转为 `failed`。

**业务示例：会议录像处理**

会议结束后先执行 `record-video` 获取录像文件。脚本根据录像结果决定下一步：需要转码时进入 `transcode-video`，否则直接进入 `save-video`。

```js
await fastify.task.services.append({
  name: 'trtcConference',
  dir: path.resolve(__dirname, './libs/tasks'),
  tasks: {
    'record-video': {
      handler: async ({ task, result }) => {
        await fastify.trtcConference.services.saveRecordMeta(result);
      },
      next: ['transcode-video', 'save-video']
    },
    'transcode-video': {
      next: 'save-video'
    },
    'save-video': {
      handler: async ({ result }) => {
        await fastify.trtcConference.services.saveRecordVideo(result);
      }
    }
  }
});
```

`record-video/index.js` 返回 `output.next` 指定下一任务：

```js
module.exports = async (fastify, options, { task }) => {
  const record = await fastify.trtc.services.checkRecord(task.input);
  return {
    name: task.input.name,
    fileId: record.fileId,
    fileUrl: record.fileUrl,
    next: record.needTranscode ? 'transcode-video' : 'save-video'
  };
};
```

当 `output.next` 为 `transcode-video` 时，会创建 `trtcConference.transcode-video`；当它为 `save-video` 时，会创建
`trtcConference.save-video`。下一任务的 `input` 使用当前任务完整 `output`，并复制当前任务 `context`。

**业务示例：多级审批**

合同审批需要依次经过部门主管、财务和法务。每一级审批任务只处理当前节点，并把审批轨迹写入 `context.approvals`。下一任务创建时会复制当前
`context`，因此后续节点可以看到前面所有审批记录。

```js
await fastify.task.services.append({
  name: 'contractApproval',
  dir: path.resolve(__dirname, './libs/tasks'),
  tasks: {
    'manager-approval': {
      next: 'finance-approval'
    },
    'finance-approval': {
      next: ['legal-approval', 'archive-contract']
    },
    'legal-approval': {
      next: 'archive-contract'
    },
    'archive-contract': {
      handler: async ({ task, context }) => {
        await fastify.contract.services.archive({
          contractId: task.input.contractId,
          approvals: context.approvals
        });
      }
    }
  }
});
```

创建第一个审批任务时写入初始上下文：

```js
await fastify.task.services.create({
  type: 'contractApproval.manager-approval',
  targetType: 'contract',
  targetId: contract.id,
  runnerType: 'system',
  input: {
    name: contract.name,
    contractId: contract.id,
    amount: contract.amount
  },
  context: {
    requestId: contract.requestId,
    approvals: []
  }
});
```

`manager-approval/index.js` 更新当前任务的 `context`：

```js
module.exports = async (fastify, options, { task }) => {
  const approvals = [
    ...(task.context.approvals || []),
    {
      node: 'manager',
      approver: 'u-manager-1',
      result: 'approved',
      time: new Date().toISOString()
    }
  ];

  await task.update({
    context: {
      ...task.context,
      approvals
    }
  });

  return {
    name: task.input.name,
    contractId: task.input.contractId,
    amount: task.input.amount
  };
};
```

`finance-approval/index.js` 可以根据金额动态决定是否进入法务审批：

```js
module.exports = async (fastify, options, { task }) => {
  const approvals = [
    ...(task.context.approvals || []),
    {
      node: 'finance',
      approver: 'u-finance-1',
      result: 'approved',
      time: new Date().toISOString()
    }
  ];

  await task.update({
    context: {
      ...task.context,
      approvals
    }
  });

  return {
    name: task.input.name,
    contractId: task.input.contractId,
    amount: task.input.amount,
    next: task.input.amount > 100000 ? 'legal-approval' : 'archive-contract'
  };
};
```

在这个流程中，`finance-approval` 会拿到主管审批后复制过来的 `context.approvals`；`legal-approval` 或 `archive-contract`
也会继续拿到财务审批后更新过的 `context`。每次创建下一任务都会深拷贝当前任务完成时的 `context`，不会和上一任务共享同一个对象引用。

##### 签名验证

使用 HMAC-SHA256 算法，签名数据格式为 `{id}|{data}`，其中 `data` 为 JSON 字符串或原始字符串。

| 接口                    | 签名 data 内容                                                                                                    |
| ----------------------- | ----------------------------------------------------------------------------------------------------------------- |
| `processNext`           | `result` 参数值（原始 JSON 字符串）                                                                               |
| `logWithSignature`      | `{ data, message }` 对象的 JSON 序列化                                                                            |
| `callbackWithSignature` | `{ code, data, message, progress }` 对象的 JSON 序列化（未传 `progress` 时与 `{ code, data, message }` 完全一致） |

> **关键设计**：未设置 `context.secret` 时 `verifySignature` 直接返回 `true`，不阻塞无密钥任务的回调。

##### 重试策略

任务执行失败时，判断是否满足自动重试条件（`retryCount < maxRetries`）：

| 条件                       | 行为                                                  |
| -------------------------- | ----------------------------------------------------- |
| `retryCount < maxRetries`  | 重置为 `pending`，`startTime` 设为当前时间 + 退避延迟 |
| `retryCount >= maxRetries` | 标记为 `failed`，记录错误信息                         |

退避公式：`delay = retryBaseDelay × 2^(retryCount - 1)`

> **关键设计**：手动调用 `retry` 接口会重置 `retryCount` 为 0，重新开始重试计数。

##### 超时检测

每次 `runner` 执行时先调用 `checkTimeout`，扫描所有 `running` / `waiting` 且 `timeout > 0` 的任务：

```
当前时间 - startedAt > timeout → 标记为 failed
```

> **关键设计**：`taskTimeout`（全局配置）和 `timeout`（任务级别）均使用毫秒作为单位。全局 `taskTimeout` 在 executor 执行时通过
> `Promise.race` 控制；任务 `timeout` 字段在 cron 轮询时检测。

##### 任务认领与僵死回收

| 机制     | 表达式 / 条件                                                 | 说明                                                             |
| -------- | ------------------------------------------------------------- | ---------------------------------------------------------------- |
| 认领候选 | `runnerType = system`、`status = pending`、`startTime <= now` | 按 `priority DESC`、`startTime ASC` 查询候选任务                 |
| 原子认领 | `id + runnerType + status + startTime` 条件更新               | 只有更新影响 1 行的任务会被当前实例执行                          |
| 僵死回收 | `resetAll({ staleOnly: true })`                               | 按类型/全局策略判定无心跳 `running`：退避重试或超限 `failed`     |
| 周期回收 | cron `runner` 内同样 `resetAll({ staleOnly: true })`          | 进程中途挂掉后不必再等下次启动；先回收再算 concurrency limit     |
| 手动重置 | `resetAll()`                                                  | 不传 `staleOnly` 时会将所有 `running` 重置为 `pending`           |

> **关键设计**：多实例部署时，任务执行前必须先认领；僵死回收只处理无心跳超时的 `running`，活任务有心跳不会被误杀。

##### 父子任务依赖

当父任务执行成功后，自动激活 `parentTaskId` 指向该父任务且状态为 `pending` 的子任务：

| 子任务 runnerType | 激活行为                          |
| ----------------- | --------------------------------- |
| `system`          | 立即调用 `processSystemTask` 执行 |
| `manual`          | 保持 `pending`，等待手动执行      |

> **关键设计**：只有父任务 **成功** 后才触发子任务，失败或取消不会激活子任务。

##### 统计数据采集

任务完成时通过 `@kne/fastify-statistics` 采集数据，channel 格式为 `{type}:{runnerType}:{completedHour}`，采集维度：

| 维度                        | 单位  | 说明                                |
| --------------------------- | ----- | ----------------------------------- |
| total                       | count | 总完成数                            |
| success / failed / canceled | count | 按状态计数                          |
| waitingTime                 | ms    | 等待时长（startedAt - createdAt）   |
| executionTime               | ms    | 执行时长（completedAt - startedAt） |
| totalTime                   | ms    | 总时长（completedAt - createdAt）   |
