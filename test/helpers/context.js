const sinon = require('sinon');
const path = require('node:path');

const createTestContext = () => {
  let fastify;
  let taskData = [];
  let taskIdCounter = 1;

  const mockUserModel = {
    findByPk: sinon.stub(),
    findOne: sinon.stub()
  };

  const mockAuthenticate = {
    user: async () => {},
    admin: async () => {},
    read: async () => {},
    write: async () => {}
  };

  const getValueByPath = (obj, path) => {
    return path.split('.').reduce((acc, key) => (acc == null ? acc : acc[key]), obj);
  };

  const matchOperatorCondition = (fieldValue, condition, Op) => {
    if (!condition || typeof condition !== 'object' || Array.isArray(condition)) {
      return fieldValue === condition;
    }
    if (Object.prototype.hasOwnProperty.call(condition, Op.between)) {
      const [start, end] = condition[Op.between] || [];
      return fieldValue >= start && fieldValue <= end;
    }
    const rangeChecks = [];
    if (Object.prototype.hasOwnProperty.call(condition, Op.gte)) rangeChecks.push(fieldValue >= condition[Op.gte]);
    if (Object.prototype.hasOwnProperty.call(condition, Op.gt)) rangeChecks.push(fieldValue > condition[Op.gt]);
    if (Object.prototype.hasOwnProperty.call(condition, Op.lte)) rangeChecks.push(fieldValue <= condition[Op.lte]);
    if (Object.prototype.hasOwnProperty.call(condition, Op.lt)) rangeChecks.push(fieldValue < condition[Op.lt]);
    if (rangeChecks.length) return rangeChecks.every(Boolean);
    if (Object.prototype.hasOwnProperty.call(condition, Op.in)) {
      const list = condition[Op.in] || [];
      return list.includes(fieldValue);
    }
    if (Object.prototype.hasOwnProperty.call(condition, Op.ne)) {
      return fieldValue !== condition[Op.ne];
    }
    if (Object.prototype.hasOwnProperty.call(condition, Op.like)) {
      const pattern = String(condition[Op.like] || '');
      const normalized = pattern.replaceAll('%', '');
      return String(fieldValue || '').includes(normalized);
    }
    return fieldValue === condition;
  };

  const matchWhere = (item, where = {}, Op) => {
    if (!where || typeof where !== 'object') return true;
    const orBranches = Op.or != null ? where[Op.or] : undefined;
    const rest = { ...where };
    if (Op.or != null && Object.prototype.hasOwnProperty.call(rest, Op.or)) {
      delete rest[Op.or];
    }

    const matchRest = Object.entries(rest).every(([key, condition]) => {
      const fieldValue = getValueByPath(item, key);
      return matchOperatorCondition(fieldValue, condition, Op);
    });
    if (orBranches == null) return matchRest;

    const branches = Array.isArray(orBranches) ? orBranches : [orBranches];
    const matchOr = branches.some(branch => {
      if (branch && typeof branch === 'object' && !Array.isArray(branch)) {
        return Object.entries(branch).every(([key, condition]) => {
          const fieldValue = getValueByPath(item, key);
          return matchOperatorCondition(fieldValue, condition, Op);
        });
      }
      return false;
    });

    return matchRest && matchOr;
  };

  const createMockTaskModel = Op => {
    return {
      create: async data => {
        const task = {
          id: `task-${taskIdCounter++}`,
          ...data,
          status: data.status || 'pending',
          progress: data.progress || 0,
          pollCount: data.pollCount || 0,
          pollResults: data.pollResults || [],
          context: data.context || {},
          options: data.options || {},
          priority: data.priority || 0,
          parentTaskId: data.parentTaskId || null,
          retryCount: data.retryCount || 0,
          maxRetries: data.maxRetries || 0,
          completedUserId: data.completedUserId || null,
          input: data.input !== undefined ? data.input : null,
          output: data.output !== undefined ? data.output : null,
          createdAt: data.createdAt || new Date(),
          updatedAt: data.updatedAt || new Date(),
          update: async function (updateData) {
            Object.assign(this, updateData);
            if (!Object.prototype.hasOwnProperty.call(updateData || {}, 'updatedAt')) {
              this.updatedAt = new Date();
            }
            return this;
          },
          set: function (key, value) {
            this[key] = value;
          },
          changed: function () {
            return true;
          },
          save: async function () {
            this.updatedAt = this.updatedAt || new Date();
            return this;
          },
          reload: async function () {
            return this;
          }
        };
        taskData.push(task);
        return task;
      },
      findByPk: async id => {
        return taskData.find(t => t.id === id) || null;
      },
      findAll: async ({ where, limit, attributes, group, order, raw } = {}) => {
        let results = taskData;
        if (where) {
          results = taskData.filter(t => matchWhere(t, where, Op));
        }

        // Handle grouped queries
        if (group) {
          const groupFields = Array.isArray(group) ? group : [group];
          const groupKeys = groupFields
            .map(g => {
              if (g && typeof g === 'object' && g.fn === 'DATE') return 'createdAt';
              if (typeof g === 'string') return g;
              return null;
            })
            .filter(Boolean);

          const groups = {};
          results.forEach(t => {
            const key = groupKeys
              .map(k => {
                const val = t[k];
                return val instanceof Date ? `${val.getFullYear()}-${String(val.getMonth() + 1).padStart(2, '0')}-${String(val.getDate()).padStart(2, '0')}` : String(val);
              })
              .join('|');

            if (!groups[key]) {
              groups[key] = { items: [], keyValues: {} };
              groupKeys.forEach(k => {
                const val = t[k];
                groups[key].keyValues[k === 'createdAt' ? 'date' : k] = val instanceof Date ? `${val.getFullYear()}-${String(val.getMonth() + 1).padStart(2, '0')}-${String(val.getDate()).padStart(2, '0')}` : val;
              });
            }
            groups[key].items.push(t);
          });

          return Object.values(groups).map(g => {
            const row = { ...g.keyValues };
            if (attributes) {
              attributes.forEach(attr => {
                if (typeof attr === 'string') {
                  row[attr] = g.items[0]?.[attr];
                } else if (Array.isArray(attr) && attr.length === 2) {
                  const [expr, alias] = attr;
                  if (expr && typeof expr === 'object' && expr.fn === 'COUNT') {
                    row[alias] = g.items.length;
                  }
                }
              });
            }
            return row;
          });
        }

        // Handle attribute projection for non-grouped queries
        if (attributes && !group) {
          const attrKeys = attributes.map(a => (typeof a === 'string' ? a : Array.isArray(a) ? a[1] : null)).filter(Boolean);
          if (raw && attrKeys.length > 0) {
            results = results.map(t => {
              const row = {};
              attrKeys.forEach(k => {
                row[k] = t[k];
              });
              return row;
            });
          }
        }

        if (order && Array.isArray(order)) {
          results = [...results].sort((a, b) => {
            for (const [key, direction] of order) {
              const aVal = a[key];
              const bVal = b[key];
              if (aVal < bVal) return direction === 'DESC' ? 1 : -1;
              if (aVal > bVal) return direction === 'DESC' ? -1 : 1;
            }
            return 0;
          });
        }

        return results.slice(0, limit);
      },
      findAndCountAll: async ({ where, offset, limit, order }) => {
        let results = taskData;
        if (where) {
          results = taskData.filter(t => matchWhere(t, where, Op));
        }

        if (order && Array.isArray(order)) {
          results = [...results].sort((a, b) => {
            for (const [key, direction] of order) {
              const aVal = a[key];
              const bVal = b[key];
              if (aVal < bVal) return direction === 'DESC' ? 1 : -1;
              if (aVal > bVal) return direction === 'DESC' ? -1 : 1;
            }
            return 0;
          });
        }

        return {
          rows: results.slice(offset, offset + limit),
          count: results.length
        };
      },
      count: async ({ where }) => {
        let results = taskData;
        if (where) {
          results = taskData.filter(t => matchWhere(t, where, Op));
        }
        return results.length;
      },
      update: async (updateData, { where }) => {
        let count = 0;
        taskData.forEach(t => {
          if (matchWhere(t, where, Op)) {
            Object.assign(t, updateData);
            if (!Object.prototype.hasOwnProperty.call(updateData || {}, 'updatedAt')) {
              t.updatedAt = new Date();
            }
            count++;
          }
        });
        return [count];
      },
      rawAttributes: {
        createdAt: { field: 'created_at' },
        completedAt: { field: 'completed_at' }
      },
      sequelize: {
        Sequelize: {
          Op,
          fn: sinon.stub().callsFake((fn, ...args) => ({ fn, args })),
          col: sinon.stub().callsFake(col => ({ col })),
          literal: sinon.stub().callsFake(lit => ({ literal: lit }))
        },
        getDialect: sinon.stub().returns('sqlite')
      }
    };
  };

  const createFastify = async (options = {}) => {
    const app = require('fastify')();
    const Op = {
      in: Symbol('in'),
      lte: Symbol('lte'),
      gte: Symbol('gte'),
      lt: Symbol('lt'),
      gt: Symbol('gt'),
      between: Symbol('between'),
      ne: Symbol('ne'),
      like: Symbol('like'),
      or: Symbol('or')
    };

    const mockTaskModel = createMockTaskModel(Op);

    // 模拟 sequelize
    app.decorate('sequelize', {
      Sequelize: {
        Op,
        fn: sinon.stub().callsFake((fn, ...args) => ({ fn, args })),
        col: sinon.stub().callsFake(col => ({ col })),
        literal: sinon.stub().callsFake(lit => ({ literal: lit }))
      },
      models: { task: mockTaskModel }
    });

    // 模拟 account
    app.decorate('account', {
      models: { user: mockUserModel },
      authenticate: mockAuthenticate
    });

    // 模拟 cron
    app.decorate('cron', {
      createJob: sinon.stub()
    });

    // 模拟 @kne/fastify-statistics v2 门面（无 .services 层）
    let mockSeriesId = 0;
    const queryTotalStub = sinon.stub().resolves({ data: 0, _count: 0, values: [] });
    // resolvesV1({list})：兼容旧的 v1 mock 写法，内部转成 v2 query.total 响应
    queryTotalStub.resolvesV1 = result => {
      mockStatQuery(queryTotalStub, (result && result.list) || []);
      return queryTotalStub;
    };
    const sseSendStub = sinon.stub().resolves();
    // v2 query.batch：内部按序复用 query.total 的 mock 行为，保证现有 mock 数据继续驱动全链路
    const queryBatchStub = sinon.stub().callsFake(async requests => {
      const results = [];
      for (const req of requests || []) {
        results.push(await queryTotalStub(req));
      }
      return results;
    });
    // v2 query.buckets：复用 query.total 的 mock 行为，按 windowStart 归入 1h 桶。
    // gives the same list data a bucket-shaped response without a real engine.
    const queryBucketsStub = sinon.stub().callsFake(async ({ metric, from, to, labels, groupBy }) => {
      const HOUR = 3600000;
      const start = new Date(from).getTime();
      const end = new Date(to).getTime();
      const byStart = new Map();
      for (let ws = Math.floor(start / HOUR) * HOUR; ws < end; ws += HOUR) {
        const bucketEnd = Math.min(ws + HOUR, end);
        if (bucketEnd <= start) continue;
        const res = await queryTotalStub({ metric, from: new Date(ws), to: new Date(bucketEnd), labels, groupBy });
        byStart.set(ws, { windowStart: ws, ...res });
      }
      return [...byStart.values()].sort((a, b) => a.windowStart - b.windowStart);
    });
    app.decorate('taskStatistics', {
      register: sinon.stub(),
      ensureSeries: sinon.stub().callsFake(() => ({ id: `series-${++mockSeriesId}`, seriesKey: 'mock' })),
      record: sinon.stub(),
      observe: sinon.stub(),
      set: sinon.stub(),
      query: {
        total: queryTotalStub,
        batch: queryBatchStub,
        buckets: queryBucketsStub,
        current: sinon.stub().resolves({ data: null, values: [] })
      },
      sse: { send: sseSendStub },
      // 兼容旧测试访问的别名（逐步迁移期保留，正式断言用新门面）
      __queryTotal: queryTotalStub,
      __queryBatch: queryBatchStub,
      __sseSend: sseSendStub
    });

    // 模拟 log（Fastify内置log，不能重新decorate，用sinon替换方法）
    const originalLog = app.log;
    const mockLog = {
      info: sinon.stub(),
      error: sinon.stub(),
      warn: sinon.stub()
    };
    app.log = mockLog;

    // 创建 task 命名空间（options.task 与默认类型合并，避免测试覆盖整表）
    const { task: taskOverrides, ...restOptions } = options;
    const taskOptions = {
      dbTableNamePrefix: 't_',
      prefix: '/api/task',
      name: 'task',
      limit: 10,
      dir: path.resolve(__dirname, '../tasks'),
      cronTime: null,
      scriptName: 'index',
      maxPollTimes: 20,
      pollInterval: 100,
      task: {
        'test-type': async ({ task, result }) => {
          return result;
        },
        'polling-type': async ({ task, result }) => {
          return result;
        },
        'next-type': async ({ task, result, context }) => {
          return result;
        },
        'progress-type': async ({ task, result }) => {
          return result;
        },
        'fail-type': async ({ task, result }) => {
          return result;
        },
        'hang-type': async ({ task, result }) => {
          return result;
        },
        'log-type': async ({ task, result }) => {
          return result;
        },
        'polling-fail-type': async ({ task, result }) => {
          return result;
        },
        'polling-pending-type': async ({ task, result }) => {
          return result;
        },
        'wait-false-type': async ({ task, result }) => {
          return result;
        },
        ...(taskOverrides || {})
      },
      getUserModel: () => mockUserModel,
      getAuthenticate: () => [mockAuthenticate.user, mockAuthenticate.admin],
      ...restOptions
    };

    // 初始化 dirs：与 index.js 保持一致
    if (!taskOptions.dirs) {
      taskOptions.dirs = [taskOptions.dir];
    } else if (!taskOptions.dirs.includes(taskOptions.dir)) {
      taskOptions.dirs = [taskOptions.dir, ...taskOptions.dirs];
    }

    app.decorate('task', {
      options: taskOptions,
      models: { task: mockTaskModel },
      services: {},
      controllers: {}
    });

    // 加载 services
    const serviceModule = require('../../libs/services/main');
    await serviceModule(app, taskOptions);

    // 加载 statistics service
    const statisticsServiceModule = require('../../libs/services/statistics');
    await statisticsServiceModule(app, taskOptions);

    // 加载 controllers
    const controllerModule = require('../../libs/controllers/main');
    await controllerModule(app, taskOptions);

    // 加载 statistics controller
    const statisticsModule = require('../../libs/controllers/statistics');
    await statisticsModule(app, taskOptions);

    return app;
  };

  const reset = () => {
    taskData = [];
    taskIdCounter = 1;
  };

  const restore = () => {
    sinon.restore();
  };

  return { createFastify, reset, restore };
};

// 模拟 fastify-statistics v2 的 query.total。
// 入参仍用 v1 风格 list（channel='type[:runnerType]'、data.sum={total,success,waitingTime...}），
// 按 metric + groupBy 聚合出 v2 响应（{ data: {groupKey: sum}, _count }），这样现有测试用例的
// mock 数据无需改写，就能驱动 adapter → parseStatList 全链路。
const TASK_COMPLETED = 'task.completed';
const DURATION_FIELDS = {
  'task.duration.waiting': 'waitingTime',
  'task.duration.execution': 'executionTime',
  'task.duration.total': 'totalTime'
};
const COMPLETED = ['success', 'failed', 'canceled'];

const parseChannel = ch => {
  const parts = String(ch || '').split(':');
  return { type: parts[0] || '', runnerType: parts[1] || '' };
};

const mockStatQuery = (queryTotalStub, list) =>
  queryTotalStub.callsFake(async ({ metric, from, to, groupBy, labels }) => {
    const start = new Date(from).getTime();
    const end = new Date(to).getTime();
    const endInclusive = end >= Date.now() - 1000;
    const inRange = (list || []).filter(item => {
      const t = new Date(item.time).getTime();
      if (!(t >= start && (t < end || (endInclusive && t === end)))) return false;
      // v2 query.total 支持 labels 过滤；mock 需按 type/runnerType 收窄，
      // 否则 runnerType 筛选用例会把所有明细都算进来。
      const { type, runnerType } = parseChannel(item.channel);
      if (labels && labels.type && type !== labels.type) return false;
      if (labels && labels.runnerType && runnerType !== labels.runnerType) return false;
      return true;
    });

    // v1 里 1 段 channel（type）是全量汇总，2 段（type:runnerType）是明细。
    // v2 实际只有带 runnerType 的 series，因此这里优先用 2 段明细；
    // 某 type 完全没有 2 段时，才把 1 段当作 runnerType='manual' 的明细。
    const hasTwoSegment = new Set(
      inRange.filter(i => parseChannel(i.channel).runnerType).map(i => parseChannel(i.channel).type)
    );

    const data = {};
    let totalSum = 0;
    let count = 0;
    for (const item of inRange) {
      const { type, runnerType: rawRt } = parseChannel(item.channel);
      const runnerType = rawRt || (hasTwoSegment.has(type) ? null : 'manual');
      if (!runnerType) continue; // 1 段汇总，已被 2 段明细覆盖
      const sum = (item.data || {}).sum || item.data || {};
      if (metric === TASK_COMPLETED) {
        for (const status of COMPLETED) {
          const n = Number(sum[status]) || 0;
          if (!n) continue;
          const key = [type, runnerType, status].join('|');
          data[key] = (data[key] || 0) + n;
          totalSum += n;
        }
        count += Number(sum.total) || 0;
      } else if (DURATION_FIELDS[metric]) {
        const field = DURATION_FIELDS[metric];
        const n = Number(sum[field]) || 0;
        if (n) {
          const key = [type, runnerType].join('|');
          data[key] = (data[key] || 0) + n;
        }
        count += Number(sum.total) || 0;
      }
    }
    const grouped = Array.isArray(groupBy) && groupBy.length > 0;
    return { data: grouped ? data : totalSum, _count: count, values: [] };
  });

module.exports = { createTestContext, mockStatQuery };
