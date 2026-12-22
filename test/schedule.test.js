const { expect } = require('chai');
const sinon = require('sinon');
const { createTestContext } = require('./helpers/context');
const { normalizeSchedule, getNextScheduleTime, getPrevScheduleTime } = require('../libs/helpers/schedule');

const at = iso => new Date(iso).getTime();
const iso = time => new Date(time).toISOString();

describe('@kne/fastify-task - 声明式周期任务', function () {
  this.timeout(10000);

  describe('normalizeSchedule', () => {
    it('should accept interval and cron schedules', () => {
      expect(normalizeSchedule({ every: 5, unit: 'minute' })).to.deep.equal({ every: 5, unit: 'minute' });
      expect(normalizeSchedule({ every: 1, unit: 'day', timezone: 'Asia/Shanghai', anchorAt: '2026-01-01T09:00:00+08:00' })).to.deep.equal({
        every: 1,
        unit: 'day',
        timezone: 'Asia/Shanghai',
        anchorAt: '2026-01-01T01:00:00.000Z'
      });
      expect(normalizeSchedule({ cron: ' 0 9 * * 1-5 ', timezone: 'Asia/Shanghai' })).to.deep.equal({ cron: '0 9 * * 1-5', timezone: 'Asia/Shanghai' });
    });

    it('should reject invalid schedules', () => {
      expect(() => normalizeSchedule(null)).to.throw('schedule 必须是对象');
      expect(() => normalizeSchedule({ every: 0, unit: 'hour' })).to.throw('every 必须为正整数');
      expect(() => normalizeSchedule({ every: 1, unit: 'fortnight' })).to.throw('unit 只能是');
      expect(() => normalizeSchedule({ every: 1, unit: 'day', anchorAt: 'bad' })).to.throw('anchorAt 必须是有效时间');
      expect(() => normalizeSchedule({ cron: 'not a cron' })).to.throw('cron 无效');
      expect(() => normalizeSchedule({ cron: '* * * * *', every: 1 })).to.throw('不能同时设置');
      expect(() => normalizeSchedule({ every: 1, unit: 'hour', timezone: 'Mars/Base' })).to.throw('timezone 无效');
    });
  });

  describe('normalizeSchedule anchorAt', () => {
    it('should parse anchorAt without offset in the declared timezone', () => {
      expect(normalizeSchedule({ every: 1, unit: 'day', timezone: 'Asia/Shanghai', anchorAt: '2026-01-01T09:00:00' }).anchorAt).to.equal('2026-01-01T01:00:00.000Z');
      expect(normalizeSchedule({ every: 1, unit: 'day', timezone: 'Asia/Shanghai', anchorAt: '2026-01-01 09:00' }).anchorAt).to.equal('2026-01-01T01:00:00.000Z');
      const schedule = normalizeSchedule({ every: 1, unit: 'day', timezone: 'Asia/Shanghai', anchorAt: '2026-01-01T09:00:00' });
      expect(iso(getNextScheduleTime(schedule, at('2026-12-22T00:00:00.000Z')))).to.equal('2026-12-22T01:00:00.000Z');
    });

    it('should keep anchorAt with explicit offset as an absolute time', () => {
      expect(normalizeSchedule({ every: 1, unit: 'day', timezone: 'Asia/Shanghai', anchorAt: '2026-01-01T09:00:00Z' }).anchorAt).to.equal('2026-01-01T09:00:00.000Z');
      expect(normalizeSchedule({ every: 1, unit: 'day', timezone: 'Asia/Shanghai', anchorAt: '2026-01-01T09:00:00+09:00' }).anchorAt).to.equal('2026-01-01T00:00:00.000Z');
    });

    it('should reject invalid anchorAt in timezone', () => {
      expect(() => normalizeSchedule({ every: 1, unit: 'day', timezone: 'Asia/Shanghai', anchorAt: 'not-a-date' })).to.throw('anchorAt 必须是有效时间');
    });
  });

  describe('getNextScheduleTime / getPrevScheduleTime', () => {
    it('should align interval beats to the default anchor', () => {
      const schedule = normalizeSchedule({ every: 5, unit: 'minute' });
      expect(iso(getNextScheduleTime(schedule, at('2026-12-22T01:02:03.000Z')))).to.equal('2026-12-22T01:05:00.000Z');
      expect(iso(getNextScheduleTime(schedule, at('2026-12-22T01:05:00.000Z')))).to.equal('2026-12-22T01:10:00.000Z');
      expect(iso(getPrevScheduleTime(schedule, at('2026-12-22T01:05:00.000Z')))).to.equal('2026-12-22T01:00:00.000Z');
    });

    it('should use timezone for day beats and month ends', () => {
      const daily = normalizeSchedule({ every: 1, unit: 'day', timezone: 'Asia/Shanghai' });
      expect(iso(getNextScheduleTime(daily, at('2026-12-22T09:00:00+08:00')))).to.equal('2026-12-22T16:00:00.000Z');
      const monthly = normalizeSchedule({ every: 1, unit: 'month', timezone: 'UTC', anchorAt: '2026-01-31T00:00:00.000Z' });
      expect(iso(getNextScheduleTime(monthly, at('2026-02-01T00:00:00.000Z')))).to.equal('2026-02-28T00:00:00.000Z');
      expect(iso(getNextScheduleTime(monthly, at('2026-02-28T00:00:00.000Z')))).to.equal('2026-03-31T00:00:00.000Z');
      const quarterly = normalizeSchedule({ every: 1, unit: 'quarter', timezone: 'UTC', anchorAt: '2026-01-01T00:00:00.000Z' });
      expect(iso(getNextScheduleTime(quarterly, at('2026-01-01T00:00:00.000Z')))).to.equal('2026-04-01T00:00:00.000Z');
    });

    it('should keep day beats at the same wall time across DST in the declared timezone', () => {
      const daily = normalizeSchedule({ every: 1, unit: 'day', timezone: 'America/New_York', anchorAt: '2026-01-01T09:00:00' });
      expect(iso(getNextScheduleTime(daily, at('2026-03-07T15:00:00.000Z')))).to.equal('2026-03-08T13:00:00.000Z');
      expect(iso(getPrevScheduleTime(daily, at('2026-03-08T13:00:00.000Z')))).to.equal('2026-03-07T14:00:00.000Z');
      const hourly = normalizeSchedule({ every: 6, unit: 'hour', timezone: 'America/New_York', anchorAt: '2026-03-08T00:00:00' });
      expect(iso(getNextScheduleTime(hourly, at('2026-03-08T05:00:00.000Z')))).to.equal('2026-03-08T11:00:00.000Z');
    });

    it('should compute cron beats in timezone', () => {
      const schedule = normalizeSchedule({ cron: '0 9 * * 1-5', timezone: 'Asia/Shanghai' });
      expect(iso(getNextScheduleTime(schedule, at('2026-12-18T10:00:00+08:00')))).to.equal('2026-12-21T01:00:00.000Z');
      expect(iso(getPrevScheduleTime(schedule, at('2026-12-21T09:00:00+08:00')))).to.equal('2026-12-18T01:00:00.000Z');
    });
  });

  describe('services.scheduleTick', () => {
    const context = createTestContext();
    let fastify;

    const setup = async (taskConfig = {}) => {
      fastify = await context.createFastify({ task: taskConfig });
      await fastify.ready();
    };

    beforeEach(() => {
      context.reset();
    });

    afterEach(async () => {
      if (fastify) {
        await fastify.close();
        fastify = null;
      }
      context.restore();
    });

    it('should reject schedule without query and query without schedule', async () => {
      let error;
      try {
        await setup({ 'scan-type': { handler: async () => {}, schedule: { every: 5, unit: 'minute' } } });
      } catch (e) {
        error = e;
      }
      expect(error?.message).to.include('query 必须是一个函数');
      error = null;
      try {
        await setup({ 'scan-type': { handler: async () => {}, query: async () => [] } });
      } catch (e) {
        error = e;
      }
      expect(error?.message).to.include('必须同时配置 schedule');
    });

    it('should create one system task per queried item with schedule info', async () => {
      const query = sinon.stub().resolves([
        { targetType: 'project', targetId: 'p1', name: '秋季校招', scriptName: 'interface1', input: { kind: 'reminder' }, schedule: { every: 3, unit: 'hour' } },
        { targetType: 'project', targetId: 'p2', input: { kind: 'reminder' }, userId: 'u1', priority: 2 }
      ]);
      await setup({ 'scan-type': { handler: async () => {}, schedule: { every: 5, unit: 'minute' }, query } });

      const result = await fastify.task.services.scheduleTick({ type: 'scan-type', tickAt: '2026-12-22T01:05:00.000Z' });

      expect(query.calledOnce).to.be.true;
      const args = query.firstCall.args[0];
      expect(iso(args.tickAt)).to.equal('2026-12-22T01:05:00.000Z');
      expect(iso(args.prevTickAt)).to.equal('2026-12-22T01:00:00.000Z');
      expect(args.schedule).to.deep.equal({ every: 5, unit: 'minute' });
      expect(result).to.include({ total: 2, skipped: 0, failed: 0 });
      expect(result.created).to.have.length(2);

      const [first, second] = await fastify.task.models.task.findAll({ where: { type: 'scan-type' } });
      expect(first).to.include({ runnerType: 'system', targetType: 'project', targetId: 'p1', scriptName: 'interface1' });
      expect(first.input).to.deep.equal({ kind: 'reminder', name: '秋季校招' });
      expect(first.options).to.deep.equal({
        schedule: { every: 3, unit: 'hour' },
        scheduleKey: 'scan-type|project|p1|2026-12-22T01:05:00.000Z',
        scheduledAt: '2026-12-22T01:05:00.000Z'
      });
      expect(second).to.include({ userId: 'u1', priority: 2 });
      expect(second.options.schedule).to.deep.equal({ every: 5, unit: 'minute' });
    });

    it('should not create duplicated tasks for the same beat', async () => {
      const query = sinon.stub().resolves([{ targetType: 'project', targetId: 'p1' }]);
      await setup({ 'scan-type': { handler: async () => {}, schedule: { every: 5, unit: 'minute' }, query } });
      const tickAt = new Date(Math.floor(Date.now() / 300000) * 300000).toISOString();

      await fastify.task.services.scheduleTick({ type: 'scan-type', tickAt });
      const again = await fastify.task.services.scheduleTick({ type: 'scan-type', tickAt });
      await fastify.task.services.scheduleTick({ type: 'scan-type', tickAt: new Date(new Date(tickAt).getTime() + 300000).toISOString() });

      expect(again).to.include({ skipped: 1 });
      expect(again.created).to.have.length(0);
      expect(await fastify.task.models.task.findAll({ where: { type: 'scan-type' } })).to.have.length(2);
    });

    it('should pre-create tasks at runAt and dedupe by runAt across ticks', async () => {
      const runAt = new Date(Date.now() + 3 * 60 * 60 * 1000).toISOString();
      const query = sinon.stub().resolves([{ targetType: 'project', targetId: 'p1', runAt }, { targetType: 'project', targetId: 'p2', runAt: 'bad' }]);
      await setup({ 'scan-type': { handler: async () => {}, schedule: { every: 5, unit: 'minute' }, query } });

      const first = await fastify.task.services.scheduleTick({ type: 'scan-type' });
      const later = await fastify.task.services.scheduleTick({ type: 'scan-type', tickAt: Date.now() + 60 * 60 * 1000 });

      expect(first).to.include({ total: 2, failed: 1 });
      expect(first.created).to.have.length(1);
      expect(later).to.include({ skipped: 1 });
      const [task] = await fastify.task.models.task.findAll({ where: { type: 'scan-type' } });
      expect(task.status).to.equal('pending');
      expect(Math.abs(new Date(task.startTime).getTime() - new Date(runAt).getTime())).to.be.at.most(1000);
      expect(task.options).to.include({ scheduleKey: `scan-type|project|p1|${runAt}`, scheduledAt: runAt });

      await fastify.task.services.cancel({ id: task.id });
      const recreated = await fastify.task.services.scheduleTick({ type: 'scan-type' });
      expect(recreated.created).to.have.length(1);
    });

    it('paused targets should not get new tasks while existing tasks stay, and resume should rebuild', async () => {
      const at = hours => new Date(Date.now() + hours * 60 * 60 * 1000).toISOString();
      let runAt = at(1);
      const query = async () => [
        { targetType: 'project', targetId: 'p1', runAt },
        { targetType: 'project', targetId: 'p2', runAt }
      ];
      await setup({ 'scan-type': { handler: async () => {}, schedule: { every: 5, unit: 'minute' }, query } });
      const { services, models } = fastify.task;
      const tasksOf = async targetId => (await models.task.findAll({ where: { type: 'scan-type', targetId } })).filter(task => task.status !== 'canceled');

      await services.scheduleTick({ type: 'scan-type' });
      await services.pauseSchedule({ type: 'scan-type', targetType: 'project', targetId: 'p1', userId: 'u1' });
      await services.pauseSchedule({ type: 'scan-type', targetType: 'project', targetId: 'p1' });
      runAt = at(4);
      const pausedTick = await services.scheduleTick({ type: 'scan-type' });

      expect(pausedTick).to.include({ total: 2, paused: 1 });
      expect(pausedTick.created).to.have.length(1);
      const p1Tasks = await tasksOf('p1');
      expect(p1Tasks).to.have.length(1);
      expect(p1Tasks[0].status).to.equal('pending');
      expect(await tasksOf('p2')).to.have.length(2);
      const [plan] = await models.schedulePlan.findAll({ where: { type: 'scan-type', targetId: 'p1' } });
      expect(plan).to.include({ status: 'paused', pausedUserId: 'u1' });

      const resumed = await services.resumeSchedule({ type: 'scan-type', targetType: 'project', targetId: 'p1' });
      expect(resumed).to.include({ status: 'running', error: null });
      expect(resumed.tick.created).to.have.length(1);
      expect(await tasksOf('p1')).to.have.length(2);
      expect(plan).to.include({ status: 'running', pausedAt: null });
    });

    it('pausing a whole type should skip every item until resumed', async () => {
      const query = async () => [{ targetType: 'project', targetId: 'p1' }, { targetType: 'project', targetId: 'p2' }];
      await setup({ 'scan-type': { handler: async () => {}, schedule: { every: 5, unit: 'minute' }, query } });
      const { services } = fastify.task;

      await services.pauseSchedule({ type: 'scan-type' });
      const paused = await services.scheduleTick({ type: 'scan-type' });
      expect(paused).to.include({ paused: 2 });
      expect(paused.created).to.have.length(0);

      const resumed = await services.resumeSchedule({ type: 'scan-type' });
      expect(resumed.tick.created).to.have.length(2);

      let error;
      try {
        await services.pauseSchedule({ type: 'missing-type' });
      } catch (e) {
        error = e;
      }
      expect(error?.message).to.include('未配置 schedule/query');
      error = null;
      try {
        await services.pauseSchedule({ type: 'scan-type', targetType: 'project', targetId: 'missing' });
      } catch (e) {
        error = e;
      }
      expect(error?.message).to.include('周期计划不存在');
    });

    it('should cache source data for query and reload when cache is missing', async () => {
      const source = sinon.stub().resolves([{ id: 'p1', at: new Date('2026-01-01T00:00:00.000Z') }]);
      const query = sinon.stub().resolves([]);
      await setup({ 'scan-type': { handler: async () => {}, schedule: { every: 5, unit: 'minute' }, source, query } });

      await fastify.task.services.scheduleTick({ type: 'scan-type' });
      await fastify.task.services.scheduleTick({ type: 'scan-type' });
      expect(source.callCount).to.equal(1);
      expect(query.firstCall.args[0].data).to.deep.equal([{ id: 'p1', at: '2026-01-01T00:00:00.000Z' }]);
      expect(query.secondCall.args[0].data).to.deep.equal(query.firstCall.args[0].data);
      expect(await fastify.task.services.getScheduleData({ type: 'scan-type' })).to.deep.equal(query.firstCall.args[0].data);
      expect(source.callCount).to.equal(1);
    });

    it('should reject non-function source or source without schedule', async () => {
      let error;
      try {
        await setup({ 'scan-type': { handler: async () => {}, schedule: { every: 5, unit: 'minute' }, query: async () => [], source: [] } });
      } catch (e) {
        error = e;
      }
      expect(error?.message).to.include('source 必须是函数');
    });

    it('refreshSchedule should reload source, cancel pending scheduled tasks of the target and tick immediately', async () => {
      let rule = { every: 3, name: '春招' };
      const source = sinon.stub().callsFake(async () => [{ id: 'p1', ...rule }]);
      const query = async ({ tickAt, data }) =>
        data.map(item => ({ targetType: 'project', targetId: item.id, name: item.name, runAt: new Date(tickAt.getTime() + item.every * 3600 * 1000) }));
      await setup({ 'scan-type': { handler: async () => {}, schedule: { every: 5, unit: 'minute' }, source, query } });

      await fastify.task.services.scheduleTick({ type: 'scan-type' });
      const manual = await fastify.task.services.create({ type: 'scan-type', runnerType: 'system', targetType: 'project', targetId: 'p1', delay: 60 });
      const [first] = (await fastify.task.models.task.findAll({ where: { type: 'scan-type' } })).filter(task => task.options?.scheduleKey);

      rule = { every: 6, name: '秋招' };
      const result = await fastify.task.services.refreshSchedule({ type: 'scan-type', targetType: 'project', targetId: 'p1' });
      expect(result).to.include({ refreshed: true, canceled: 1, error: null });
      expect(result.tick.created).to.have.length(1);
      expect(source.callCount).to.equal(2);
      expect((await fastify.task.models.task.findByPk(first.id)).status).to.equal('canceled');
      expect((await fastify.task.models.task.findByPk(manual.id)).status).to.equal('pending');
      const created = await fastify.task.models.task.findByPk(result.tick.created[0]);
      expect(created.input.name).to.equal('秋招');
      expect(new Date(created.startTime).getTime() - Date.now()).to.be.above(5 * 3600 * 1000);
    });

    it('refreshSchedule with a target should only rebuild that target even when runAt depends on tickAt', async () => {
      const source = sinon.stub().resolves([{ id: 'p1' }, { id: 'p2' }]);
      const query = sinon.stub().callsFake(async ({ tickAt, data }) => data.map(item => ({ targetType: 'project', targetId: item.id, runAt: new Date(tickAt.getTime() + 3600 * 1000) })));
      await setup({ 'scan-type': { handler: async () => {}, schedule: { every: 5, unit: 'minute' }, source, query } });

      await fastify.task.services.scheduleTick({ type: 'scan-type', tickAt: Date.now() });
      const result = await fastify.task.services.refreshSchedule({ type: 'scan-type', targetType: 'project', targetId: 'p1' });

      expect(result).to.include({ canceled: 1 });
      expect(result.tick).to.include({ total: 1 });
      expect(result.tick.created).to.have.length(1);
      expect(query.lastCall.args[0]).to.include({ targetType: 'project', targetId: 'p1' });
      const tasks = await fastify.task.models.task.findAll({ where: { type: 'scan-type' } });
      const pendingOf = id => tasks.filter(task => task.targetId === id && task.status === 'pending');
      expect(pendingOf('p1')).to.have.length(1);
      expect(pendingOf('p2')).to.have.length(1);
    });

    it('should dedupe by scheduleKey even when prevTickAt is later than the existing task', async () => {
      const query = sinon.stub().resolves([{ targetType: 'project', targetId: 'p1' }]);
      await setup({ 'scan-type': { handler: async () => {}, schedule: { every: 5, unit: 'minute' }, query } });
      const tickAt = new Date(Math.floor(Date.now() / 300000) * 300000).toISOString();

      await fastify.task.services.scheduleTick({ type: 'scan-type', tickAt });
      const again = await fastify.task.services.scheduleTick({ type: 'scan-type', tickAt, prevTickAt: Date.now() + 60 * 1000 });

      expect(again).to.include({ skipped: 1 });
      expect(await fastify.task.models.task.findAll({ where: { type: 'scan-type' } })).to.have.length(1);
    });

    it('refreshSchedule should use fastify.KVCache when present and not throw when source fails', async () => {
      const store = new Map();
      const calls = [];
      const kv = {
        get: async key => store.get(key) ?? null,
        set: async (key, value) => calls.push(['set', key]) && store.set(key, value),
        del: async key => calls.push(['del', key]) && store.delete(key)
      };
      const source = sinon.stub().resolves([]);
      fastify = await context.createFastify({ task: { 'scan-type': { handler: async () => {}, schedule: { every: 5, unit: 'minute' }, source, query: async () => [] } } });
      fastify.decorate('KVCache', kv);
      await fastify.ready();

      await fastify.task.services.getScheduleData({ type: 'scan-type' });
      expect(calls).to.deep.equal([['set', 'fastify-task:task:schedule:scan-type']]);
      expect(store.get('fastify-task:task:schedule:scan-type').data).to.deep.equal([]);
      source.rejects(new Error('db down'));
      const result = await fastify.task.services.refreshSchedule({ type: 'scan-type' });
      expect(result).to.include({ refreshed: false, error: 'db down' });
      expect(result.tick).to.equal(null);
      source.resolves([]);
      expect((await fastify.task.services.scheduleTick({ type: 'scan-type' })).total).to.equal(0);
      expect(calls).to.deep.include(['del', 'fastify-task:task:schedule:scan-type']);
    });

    it('refreshSchedule should keep pending tasks when source fails', async () => {
      const source = sinon.stub().resolves([{ id: 'p1' }]);
      const query = async ({ tickAt, data }) => data.map(item => ({ targetType: 'project', targetId: item.id, runAt: new Date(tickAt.getTime() + 3600 * 1000) }));
      await setup({ 'scan-type': { handler: async () => {}, schedule: { every: 5, unit: 'minute' }, source, query } });
      const { created } = await fastify.task.services.scheduleTick({ type: 'scan-type' });

      source.rejects(new Error('db down'));
      const result = await fastify.task.services.refreshSchedule({ type: 'scan-type', targetType: 'project', targetId: 'p1' });
      expect(result).to.include({ refreshed: false, canceled: 0, tick: null, error: 'db down' });
      expect((await fastify.task.models.task.findByPk(created[0])).status).to.equal('pending');
    });

    it('refreshSchedule should not cancel scheduled tasks that are already due', async () => {
      const runAt = new Date(Date.now() - 60 * 1000);
      let items = [{ targetType: 'project', targetId: 'p1', runAt }];
      await setup({ 'scan-type': { handler: async () => {}, schedule: { every: 5, unit: 'minute' }, query: async () => items } });
      const { created } = await fastify.task.services.scheduleTick({ type: 'scan-type' });
      await new Promise(resolve => setTimeout(resolve, 5));

      items = [{ targetType: 'project', targetId: 'p1', runAt: new Date(Date.now() + 3600 * 1000) }];
      const result = await fastify.task.services.refreshSchedule({ type: 'scan-type', targetType: 'project', targetId: 'p1' });
      expect(result).to.include({ canceled: 0 });
      expect(result.tick.created).to.have.length(1);
      expect((await fastify.task.models.task.findByPk(created[0])).status).to.equal('pending');
    });

    it('should serialize concurrent ticks and refreshes of the same type to avoid duplicated tasks', async () => {
      const runAt = new Date(Date.now() + 3600 * 1000);
      const query = async () => {
        await new Promise(resolve => setTimeout(resolve, 10));
        return [{ targetType: 'project', targetId: 'p1', runAt }];
      };
      await setup({ 'scan-type': { handler: async () => {}, schedule: { every: 5, unit: 'minute' }, query } });

      const results = await Promise.all([
        fastify.task.services.scheduleTick({ type: 'scan-type' }),
        fastify.task.services.scheduleTick({ type: 'scan-type' }),
        fastify.task.services.refreshSchedule({ type: 'scan-type' })
      ]);
      const tasks = (await fastify.task.models.task.findAll({ where: { type: 'scan-type' } })).filter(task => task.status === 'pending');
      expect(tasks).to.have.length(1);
      expect(results[0].created).to.have.length(1);
      expect(results[1]).to.include({ skipped: 1 });
      expect(results[2]).to.include({ canceled: 1 });
    });

    it('should reload source after sourceTtl seconds', async () => {
      const clock = sinon.useFakeTimers({ now: Date.now(), toFake: ['Date'] });
      try {
        const source = sinon.stub().resolves([]);
        await setup({ 'scan-type': { handler: async () => {}, schedule: { every: 5, unit: 'minute' }, source, sourceTtl: 60, query: async () => [] } });
        await fastify.task.services.getScheduleData({ type: 'scan-type' });
        clock.tick(59 * 1000);
        await fastify.task.services.getScheduleData({ type: 'scan-type' });
        expect(source.callCount).to.equal(1);
        clock.tick(1000);
        await fastify.task.services.getScheduleData({ type: 'scan-type' });
        expect(source.callCount).to.equal(2);
      } finally {
        clock.restore();
      }
    });

    it('should default sourceTtl to 3600 seconds when source is configured', async () => {
      const clock = sinon.useFakeTimers({ now: Date.now(), toFake: ['Date'] });
      try {
        const source = sinon.stub().resolves([]);
        await setup({ 'scan-type': { handler: async () => {}, schedule: { every: 5, unit: 'minute' }, source, query: async () => [] } });
        await fastify.task.services.getScheduleData({ type: 'scan-type' });
        clock.tick(3599 * 1000);
        await fastify.task.services.getScheduleData({ type: 'scan-type' });
        expect(source.callCount).to.equal(1);
        clock.tick(1000);
        await fastify.task.services.getScheduleData({ type: 'scan-type' });
        expect(source.callCount).to.equal(2);
      } finally {
        clock.restore();
      }
    });

    it('should reject invalid sourceTtl', async () => {
      const base = { handler: async () => {}, schedule: { every: 5, unit: 'minute' }, query: async () => [] };
      let error;
      try {
        await setup({ 'scan-type': { ...base, sourceTtl: 60 } });
      } catch (e) {
        error = e;
      }
      expect(error?.message).to.include('sourceTtl 时必须同时配置 source');
      error = null;
      try {
        await setup({ 'scan-type': { ...base, source: async () => [], sourceTtl: -1 } });
      } catch (e) {
        error = e;
      }
      expect(error?.message).to.include('sourceTtl 必须是非负整数');
    });

    it('should ignore invalid items and keep going when one item fails', async () => {
      const query = sinon.stub().resolves([null, 'x', { targetType: 'project', targetId: 'p1', scriptName: 'bad name' }, { targetType: 'project', targetId: 'p2' }]);
      await setup({ 'scan-type': { handler: async () => {}, schedule: { every: 5, unit: 'minute' }, query } });

      const result = await fastify.task.services.scheduleTick({ type: 'scan-type' });

      expect(result).to.include({ total: 2, failed: 1 });
      expect(result.created).to.have.length(1);
    });

    it('should throw for tasks without schedule', async () => {
      await setup();
      let error;
      try {
        await fastify.task.services.scheduleTick({ type: 'test-type' });
      } catch (e) {
        error = e;
      }
      expect(error?.message).to.include('未配置 schedule/query');
    });
  });

  describe('KVCache 回退', () => {
    const context = createTestContext();
    let fastify;

    beforeEach(() => {
      context.reset();
    });

    afterEach(async () => {
      if (fastify) {
        await fastify.close();
        fastify = null;
      }
      context.restore();
    });

    const declaration = source => ({ 'scan-type': { handler: async () => {}, schedule: { every: 5, unit: 'minute' }, source, query: async () => [] } });

    it('should fall back to process memory with a warning when neither KVCache nor kvCache is provided', async () => {
      fastify = await context.createFastify({ task: declaration(async () => [3]) });
      await fastify.ready();
      expect(fastify.KVCache).to.equal(undefined);
      expect(await fastify.task.services.getScheduleData({ type: 'scan-type' })).to.deep.equal([3]);
      expect(fastify.log.warn.calledWithMatch(sinon.match(/未注册 fastify.KVCache/))).to.be.true;
    });
  });

  describe('services.startSchedules', () => {
    const context = createTestContext();
    let fastify;
    let clock;

    beforeEach(() => {
      context.reset();
    });

    afterEach(async () => {
      if (clock) {
        clock.restore();
        clock = null;
      }
      if (fastify) {
        await fastify.close();
        fastify = null;
      }
      context.restore();
    });

    const flush = async () => {
      for (let i = 0; i < 20; i += 1) {
        await Promise.resolve();
      }
    };

    it('should call query on each beat and keep running after query errors', async () => {
      const query = sinon.stub();
      query.onFirstCall().rejects(new Error('db down'));
      query.resolves([{ targetType: 'project', targetId: 'p1' }]);
      fastify = await context.createFastify({ task: { 'scan-type': { handler: async () => {}, schedule: { every: 5, unit: 'minute' }, query } } });
      await fastify.ready();
      clock = sinon.useFakeTimers({ now: at('2026-12-22T01:02:00.000Z'), toFake: ['setTimeout', 'clearTimeout', 'Date'] });

      expect(fastify.task.services.startSchedules()).to.deep.equal(['scan-type']);
      expect(fastify.task.services.startSchedules()).to.deep.equal(['scan-type']);
      await clock.tickAsync(3 * 60 * 1000);
      await flush();
      expect(query.callCount).to.equal(1);
      expect(fastify.log.error.calledWithMatch(sinon.match.any, '周期任务查询失败')).to.be.true;

      await clock.tickAsync(5 * 60 * 1000);
      await flush();
      expect(query.callCount).to.equal(2);
      expect(iso(query.secondCall.args[0].tickAt)).to.equal('2026-12-22T01:10:00.000Z');
      expect(await fastify.task.models.task.findAll({ where: { type: 'scan-type' } })).to.have.length(1);

      fastify.task.services.stopSchedules();
      await clock.tickAsync(10 * 60 * 1000);
      expect(query.callCount).to.equal(2);
    });

    it('should pre-create runAt tasks on timer beats and dedupe them on later beats', async () => {
      const runAt = '2026-12-22T04:00:00.000Z';
      const query = sinon.stub().resolves([{ targetType: 'project', targetId: 'p1', name: '项目A', runAt }]);
      fastify = await context.createFastify({ task: { 'scan-type': { handler: async () => {}, schedule: { every: 5, unit: 'minute' }, query } } });
      await fastify.ready();
      clock = sinon.useFakeTimers({ now: at('2026-12-22T01:02:00.000Z'), toFake: ['setTimeout', 'clearTimeout', 'Date'] });

      fastify.task.services.startSchedules();
      await clock.tickAsync(3 * 60 * 1000);
      await flush();
      await clock.tickAsync(5 * 60 * 1000);
      await flush();
      fastify.task.services.stopSchedules();

      expect(query.callCount).to.equal(2);
      const tasks = await fastify.task.models.task.findAll({ where: { type: 'scan-type' } });
      expect(tasks).to.have.length(1);
      expect(tasks[0].status).to.equal('pending');
      expect(iso(tasks[0].startTime)).to.equal(runAt);
      expect(tasks[0].options).to.include({ scheduledAt: runAt, scheduleKey: `scan-type|project|p1|${runAt}` });
    });

    it('should start timers for schedule tasks appended after startSchedules', async () => {
      const query = sinon.stub().resolves([]);
      fastify = await context.createFastify();
      await fastify.ready();
      clock = sinon.useFakeTimers({ now: at('2026-12-22T01:02:00.000Z'), toFake: ['setTimeout', 'clearTimeout', 'Date'] });

      await fastify.task.services.append({ name: 'ext', tasks: { early: { handler: async () => {}, schedule: { every: 5, unit: 'minute' }, query } } });
      await clock.tickAsync(5 * 60 * 1000);
      await flush();
      expect(query.callCount).to.equal(0);

      fastify.task.services.startSchedules();
      const lateQuery = sinon.stub().resolves([]);
      await fastify.task.services.append({ name: 'ext', tasks: { late: { handler: async () => {}, schedule: { every: 5, unit: 'minute' }, query: lateQuery } } });
      await clock.tickAsync(5 * 60 * 1000);
      await flush();
      fastify.task.services.stopSchedules();

      expect(query.callCount).to.equal(1);
      expect(lateQuery.callCount).to.equal(1);
    });

    it('should not start timers for declarations without schedule', async () => {
      fastify = await context.createFastify();
      await fastify.ready();
      expect(fastify.task.services.startSchedules()).to.deep.equal([]);
    });
  });
});
