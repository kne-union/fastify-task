const { expect } = require('chai');
const sinon = require('sinon');
const os = require('node:os');
const path = require('node:path');
const Fastify = require('fastify');
const fp = require('fastify-plugin');
const { createTestContext, mockStatQuery } = require('./helpers/context');

// 评审修复回归：instanceId 兜底 / provider 分支 / completeness 透传 / seriesCache 上限
describe('@kne/fastify-task - statistics review fixes', function () {
  this.timeout(10000);

  describe('Gauge provider 分派（修复 pending 死分支）', () => {
    const context = createTestContext();
    let fastify;

    beforeEach(() => context.reset());
    afterEach(async () => {
      if (fastify) {
        await fastify.close();
        fastify = null;
      }
      context.restore();
    });

    const getProvider = name => {
      const call = fastify.taskStatistics.register.getCalls().find(c => c.args[0] && c.args[0].name === name);
      return call && call.args[0].provider;
    };

    it('task.pending provider 应返回 pending 状态的任务数（旧实现恒为空）', async () => {
      fastify = await context.createFastify();
      await fastify.ready();

      await fastify.task.models.task.create({ type: 't', runnerType: 'manual', status: 'pending' });
      await fastify.task.models.task.create({ type: 't', runnerType: 'manual', status: 'pending' });
      await fastify.task.models.task.create({ type: 't', runnerType: 'system', status: 'running' });

      const provider = getProvider('task.pending');
      expect(provider).to.be.a('function');
      const result = await provider({});
      expect(result.values).to.have.length(1);
      expect(result.values[0].labels).to.deep.equal({ type: 't', runnerType: 'manual' });
      expect(result.values[0].value).to.equal(2);
    });

    it('task.running / task.waiting 应按各自状态分派，waiting 含 pending', async () => {
      fastify = await context.createFastify();
      await fastify.ready();

      await fastify.task.models.task.create({ type: 't', runnerType: 'manual', status: 'pending' });
      await fastify.task.models.task.create({ type: 't', runnerType: 'manual', status: 'waiting' });
      await fastify.task.models.task.create({ type: 't', runnerType: 'system', status: 'running' });

      const running = await getProvider('task.running')({});
      const waiting = await getProvider('task.waiting')({});
      expect(running.values).to.have.length(1);
      expect(running.values[0].labels.runnerType).to.equal('system');
      expect(running.values[0].value).to.equal(1);
      // waiting 指标口径包含 waiting + pending（与 buildSseData 一致）
      const waitingTotal = waiting.values.reduce((n, v) => n + v.value, 0);
      expect(waitingTotal).to.equal(2);
    });

    it('4 个 gauge 只注册一次（registerTaskMetrics 一次调用，无重复覆盖）', async () => {
      fastify = await context.createFastify();
      await fastify.ready();
      const names = fastify.taskStatistics.register.getCalls().map(c => c.args[0] && c.args[0].name);
      for (const gauge of ['task.status_count', 'task.waiting', 'task.running', 'task.pending']) {
        expect(names.filter(n => n === gauge)).to.have.length(1);
      }
    });

    it('4 个 gauge provider 并发回源时共享一次 DB 查询（TTL 内去重）', async () => {
      fastify = await context.createFastify();
      await fastify.ready();

      await fastify.task.models.task.create({ type: 't', runnerType: 'manual', status: 'running' });
      const findAllSpy = sinon.spy(fastify.task.models.task, 'findAll');
      try {
        const gauges = ['task.status_count', 'task.waiting', 'task.running', 'task.pending'];
        // 同一批并发刷新：应合并为一次 findAll，而非 4 次相同 group-by
        await Promise.all(gauges.map(name => getProvider(name)({})));
        expect(findAllSpy.callCount).to.equal(1);
      } finally {
        findAllSpy.restore();
      }
    });

    it('4 个当前状态 gauge 的 staleness 应为 5s（与 SSE 轮询对齐，避免 0s 重复回源 / 5m 滞后）', async () => {
      fastify = await context.createFastify();
      await fastify.ready();
      for (const gauge of ['task.status_count', 'task.waiting', 'task.running', 'task.pending']) {
        const call = fastify.taskStatistics.register.getCalls().find(c => c.args[0] && c.args[0].name === gauge);
        expect(call.args[0].staleness, `${gauge} staleness`).to.equal('5s');
      }
    });

    it('status_count provider 应按 status 聚合，多个 type/runnerType 的同类 status 不互相覆盖', async () => {
      fastify = await context.createFastify();
      await fastify.ready();
      // 3 个不同 (type,runnerType) 组合，都是 running —— 旧实现会 push 3 个同 label 的 value，
      // 真实引擎 set 到同一 series 后只剩最后一个（3 → 1）。修复后应聚合成单个 value=3。
      await fastify.task.models.task.create({ type: 't1', runnerType: 'manual', status: 'running' });
      await fastify.task.models.task.create({ type: 't2', runnerType: 'system', status: 'running' });
      await fastify.task.models.task.create({ type: 't3', runnerType: 'manual', status: 'running' });

      const result = await getProvider('task.status_count')({});
      const runningValues = result.values.filter(v => v.labels.status === 'running');
      expect(runningValues).to.have.length(1);
      expect(runningValues[0].value).to.equal(3);
    });

    it('waiting provider 应把同 (type,runnerType) 的 waiting+pending 聚合为单个 value', async () => {
      fastify = await context.createFastify();
      await fastify.ready();
      // 同 (t,manual) 下 1 个 waiting + 1 个 pending —— labelNames 只有 [type,runnerType]，
      // 必须合并成单个 value=2，否则真实引擎 set 会互相覆盖。
      await fastify.task.models.task.create({ type: 't', runnerType: 'manual', status: 'waiting' });
      await fastify.task.models.task.create({ type: 't', runnerType: 'manual', status: 'pending' });

      const result = await getProvider('task.waiting')({});
      expect(result.values).to.have.length(1);
      expect(result.values[0].value).to.equal(2);
    });
  });

  describe('completeness 透传', () => {
    const context = createTestContext();
    let fastify;

    beforeEach(() => context.reset());
    afterEach(async () => {
      if (fastify) {
        await fastify.close();
        fastify = null;
      }
      context.restore();
    });

    it('query.total 返回 incomplete/unrecoverable 时，history 结果应透传', async () => {
      fastify = await context.createFastify();
      await fastify.ready();
      fastify.taskStatistics.query.total.callsFake(async () => ({
        data: {},
        _count: 0,
        values: [],
        completeness: 'incomplete',
        incompleteWindows: ['t|w1'],
        unrecoverableWindows: []
      }));

      const result = await fastify.task.services.queryStatistics({ range: '7d' });
      expect(result.completeness).to.equal('incomplete');
      expect(result.incompleteWindows).to.include('t|w1');
    });

    it('统计查询抛错时应标 unrecoverable，不伪装成完整的 0', async () => {
      fastify = await context.createFastify();
      await fastify.ready();
      fastify.taskStatistics.query.total.rejects(new Error('boom'));

      const result = await fastify.task.services.queryStatistics({ range: '7d' });
      expect(result.completeness).to.equal('unrecoverable');
    });

    it('SSE fetchData 结果应带 completeness', async () => {
      fastify = await context.createFastify();
      await fastify.ready();
      fastify.taskStatistics.query.total.callsFake(async () => ({
        data: {},
        _count: 0,
        values: [],
        completeness: 'unrecoverable',
        unrecoverableWindows: ['t|w2']
      }));
      await fastify.inject({ method: 'GET', url: '/api/task/statistics/sse' });
      const { fetchData } = fastify.taskStatistics.sse.send.firstCall.args[1];
      const result = await fetchData({});
      expect(result.completeness).to.equal('unrecoverable');
      expect(result.unrecoverableWindows).to.include('t|w2');
    });
  });

  describe('query.current 统一入口消费', () => {
    const context = createTestContext();
    let fastify;

    beforeEach(() => context.reset());
    afterEach(async () => {
      if (fastify) {
        await fastify.close();
        fastify = null;
      }
      context.restore();
    });

    it('SSE 当前状态应优先取 task.status_count gauge 的值', async () => {
      fastify = await context.createFastify();
      await fastify.ready();
      await fastify.task.models.task.create({ type: 't', runnerType: 'manual', status: 'running' });

      fastify.taskStatistics.query.current.callsFake(async ({ metric }) => {
        if (metric === 'task.status_count') {
          return {
            values: [
              { labels: { status: 'running' }, value: 9 },
              { labels: { status: 'pending' }, value: 4 }
            ]
          };
        }
        return { values: [] };
      });

      await fastify.inject({ method: 'GET', url: '/api/task/statistics/sse' });
      const { fetchData } = fastify.taskStatistics.sse.send.firstCall.args[1];
      const result = await fetchData({});
      expect(result.byStatus.running).to.equal(9);
      expect(result.byStatus.waiting).to.equal(4); // pending 合并进 waiting
    });

    it('gauge 失败时应回退事实源，不丢当前状态', async () => {
      fastify = await context.createFastify();
      await fastify.ready();
      await fastify.task.models.task.create({ type: 't', runnerType: 'manual', status: 'running' });
      fastify.taskStatistics.query.current.rejects(new Error('provider down'));

      await fastify.inject({ method: 'GET', url: '/api/task/statistics/sse' });
      const { fetchData } = fastify.taskStatistics.sse.send.firstCall.args[1];
      const result = await fetchData({});
      expect(result.byStatus.running).to.equal(1); // 来自 DB 兜底
    });

    it('provider 返回 stale:true + 旧值时不得覆盖新鲜 DB 值（真实引擎 circuit open 行为）', async () => {
      fastify = await context.createFastify();
      await fastify.ready();
      await fastify.task.models.task.create({ type: 't', runnerType: 'manual', status: 'running' });
      // 真实 v2：provider 失败不抛错，返回 stale:true + 旧快照
      fastify.taskStatistics.query.current.resolves({ data: null, values: [{ labels: { status: 'running' }, value: 99 }], stale: true });

      await fastify.inject({ method: 'GET', url: '/api/task/statistics/sse' });
      const { fetchData } = fastify.taskStatistics.sse.send.firstCall.args[1];
      const result = await fetchData({});
      expect(result.byStatus.running).to.equal(1); // 用 DB 新鲜值，不用 stale 的 99
    });

    it('带 runnerType 过滤时不得用全量 gauge 覆盖过滤后的 DB 值', async () => {
      fastify = await context.createFastify();
      await fastify.ready();
      await fastify.task.models.task.create({ type: 't', runnerType: 'manual', status: 'running' });
      await fastify.task.models.task.create({ type: 't', runnerType: 'system', status: 'running' });
      // gauge 返回全量（无过滤维度）：running=2，若覆盖会污染 manual=1 的过滤结果
      fastify.taskStatistics.query.current.resolves({ data: null, values: [{ labels: { status: 'running' }, value: 2 }], stale: false });

      await fastify.inject({ method: 'GET', url: '/api/task/statistics/sse' });
      const { fetchData } = fastify.taskStatistics.sse.send.firstCall.args[1];
      const result = await fetchData({ runnerType: 'manual' });
      expect(result.byStatus.running).to.equal(1); // manual 过滤值，不被全量 2 覆盖
    });
  });

  describe('hourly 趋势带 runnerType 过滤（修复过滤时 trend 全空）', () => {
    const context = createTestContext();
    let fastify;

    beforeEach(() => context.reset());
    afterEach(async () => {
      if (fastify) {
        await fastify.close();
        fastify = null;
      }
      context.restore();
    });

    // 带 runnerType 过滤时，adapter 只产出 2 段 channel（type:runnerType）。
    // 修复前 queryHourlyWindows 的 includeSummary=!runnerTypeName 恒 false，
    // 导致 hourlyTrend/hourlyTrendByStatus/hourlyTrendByType 全空。
    const mockTwoSegmentOnly = () => {
      const hourStart = new Date();
      hourStart.setMinutes(0, 0, 0);
      const inHour = new Date(hourStart.getTime() + 60 * 1000);
      mockStatQuery(fastify.taskStatistics.query.total, [
        {
          channel: 't1:manual',
          period: 'h',
          time: inHour,
          data: { sum: { total: 4, success: 3, failed: 1, canceled: 0, waitingTime: 400, executionTime: 800, totalTime: 1200 } }
        },
        {
          channel: 't1:system',
          period: 'h',
          time: inHour,
          data: { sum: { total: 2, success: 2, failed: 0, canceled: 0, waitingTime: 200, executionTime: 400, totalTime: 600 } }
        }
      ]);
    };

    it('queryStatistics 带 runnerType 过滤时 hourlyTrend 应有数据（修复前为空）', async () => {
      fastify = await context.createFastify();
      await fastify.ready();
      mockTwoSegmentOnly();

      const result = await fastify.task.services.queryStatistics({ range: '7d', runnerType: 'manual' });
      expect(result.hourlyTrend.length).to.be.greaterThan(0);
      const total = result.hourlyTrend.reduce((n, h) => n + h.total, 0);
      // 只统计 manual，system 的 2 段不应计入
      expect(total).to.equal(4);
      // hourlyCompletionTrend 同样应带出过滤后的明细
      expect(result.hourlyCompletionTrend.length).to.be.greaterThan(0);
      expect(result.hourlyCompletionTrend.every(h => h.runnerType === 'manual')).to.equal(true);
    });

    it('SSE 带 runnerType 过滤时 hourlyTrend/intervalTrend 应有数据（修复前为空）', async () => {
      fastify = await context.createFastify();
      await fastify.ready();
      mockTwoSegmentOnly();

      await fastify.inject({ method: 'GET', url: '/api/task/statistics/sse?runnerType=manual' });
      const sendArg = fastify.taskStatistics.sse.send.firstCall.args[1];
      const result = await sendArg.fetchData({ runnerType: 'manual' });
      expect(result.hourlyTrend.length).to.be.greaterThan(0);
      expect(result.intervalTrend.length).to.be.greaterThan(0);
    });
  });

  describe('seriesCache 上限', () => {
    const context = createTestContext();
    let fastify;

    beforeEach(() => context.reset());
    afterEach(async () => {
      if (fastify) {
        await fastify.close();
        fastify = null;
      }
      context.restore();
    });

    it('不同 runnerType 超过上限时应淘汰，ensureSeries 调用数 > 缓存上限', async () => {
      fastify = await context.createFastify({ statisticsSeriesCacheMax: 3 });
      await fastify.ready();
      const taskContext = require('../libs/helpers/task-service-context')(fastify, fastify.task.options);
      for (let i = 0; i < 6; i++) {
        await taskContext.collectTaskStatistics({
          type: 't',
          runnerType: `rt-${i}`,
          status: 'success',
          createdAt: new Date(Date.now() - 1000),
          completedAt: new Date()
        });
      }
      // 若无上限，ensureSeries 只会调用 1 次（首个组合命中后一直复用）；
      // 上限 3 + 6 个不同 runnerType 会触发淘汰，调用数应 >= 4
      expect(fastify.taskStatistics.ensureSeries.callCount).to.be.greaterThan(3);
    });
  });

  describe('instanceId 兜底（真实插件）', () => {
    const createApp = async ({ instanceId } = {}) => {
      const fastify = Fastify({ logger: false });
      await fastify.register(require('@kne/fastify-sequelize'), { db: { dialect: 'sqlite', storage: ':memory:', logging: false } });
      await fastify.register(
        fp(
          async instance => {
            instance.decorate('cron', { createJob: sinon.stub() });
          },
          { name: 'fastify-cron' }
        )
      );
      let userModel;
      await fastify.register(
        fp(async instance => {
          userModel = instance.sequelize.instance.define('startupUser2', {});
        })
      );
      const opts = {
        cronTime: null,
        dir: path.resolve(__dirname, './tasks'),
        getUserModel: () => userModel,
        getAuthenticate: () => []
      };
      if (instanceId) opts.statisticsInstanceId = instanceId;
      await fastify.register(require('../index'), opts);
      await fastify.ready();
      return fastify;
    };

    it('未配置时 instanceId 应为 hostname:pid，而非 local', async () => {
      const fastify = await createApp();
      try {
        expect(fastify.taskStatistics.instanceId).to.equal(`${os.hostname()}:${process.pid}`);
      } finally {
        await fastify.close();
      }
    });

    it('显式配置时 instanceId 应使用配置值', async () => {
      const fastify = await createApp({ instanceId: 'my-instance' });
      try {
        expect(fastify.taskStatistics.instanceId).to.equal('my-instance');
      } finally {
        await fastify.close();
      }
    });
  });
});
