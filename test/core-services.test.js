const { expect } = require('chai');
const sinon = require('sinon');
const path = require('node:path');
const crypto = require('node:crypto');
const { createTestContext } = require('./helpers/context');

describe('@kne/fastify-task - core services', function () {
  this.timeout(10000);

  const context = createTestContext();
  let fastify;

  const createFastify = async options => {
    fastify = await context.createFastify(options);
    return fastify;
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

  describe('服务功能测试 - create', () => {
    it('should create task successfully', async () => {
      fastify = await createFastify();
      await fastify.ready();

      const task = await fastify.task.services.create({
        userId: 'user-1',
        input: { name: 'test' },
        type: 'test-type',
        targetId: 'target-1',
        targetType: 'document',
        runnerType: 'manual'
      });

      expect(task).to.exist;
      expect(task.type).to.equal('test-type');
      expect(task.status).to.equal('pending');
      expect(task.targetId).to.equal('target-1');
    });

    it('should auto-register and create task when type is not explicitly declared', async () => {
      fastify = await createFastify();
      await fastify.ready();

      const task = await fastify.task.services.create({
        type: 'undefined-type',
        targetId: 'target-1',
        targetType: 'document'
      });

      expect(task).to.exist;
      expect(task.type).to.equal('undefined-type');
      expect(task.status).to.equal('pending');
    });

    it('should set delayed start time when delay is provided', async () => {
      fastify = await createFastify();
      await fastify.ready();

      const delay = 60;
      const beforeCreate = Date.now();
      const task = await fastify.task.services.create({
        type: 'test-type',
        targetId: 'target-1',
        targetType: 'document',
        delay
      });

      expect(task.startTime.getTime()).to.be.greaterThan(beforeCreate + 1000 * delay - 100);
    });
  });

  describe('服务功能测试 - detail', () => {
    it('should return task by id', async () => {
      fastify = await createFastify();
      await fastify.ready();

      const created = await fastify.task.services.create({
        type: 'test-type',
        targetId: 'target-1',
        targetType: 'document'
      });

      const task = await fastify.task.services.detail({ id: created.id });
      expect(task).to.exist;
      expect(task.id).to.equal(created.id);
    });

    it('should throw error when task not found', async () => {
      fastify = await createFastify();
      await fastify.ready();

      try {
        await fastify.task.services.detail({ id: 'non-existent' });
        throw new Error('Should have thrown');
      } catch (e) {
        expect(e.message).to.equal('任务不存在');
      }
    });
  });

  describe('服务功能测试 - list', () => {
    it('should return paginated task list', async () => {
      fastify = await createFastify();
      await fastify.ready();

      await fastify.task.services.create({
        type: 'test-type',
        targetId: 'target-1',
        targetType: 'document'
      });
      await fastify.task.services.create({
        type: 'test-type',
        targetId: 'target-2',
        targetType: 'image'
      });

      const result = await fastify.task.services.list({
        perPage: 10,
        currentPage: 1
      });

      expect(result.pageData).to.exist;
      expect(result.totalCount).to.equal(2);
    });

    it('should filter tasks by type', async () => {
      fastify = await createFastify();
      await fastify.ready();

      await fastify.task.services.create({
        type: 'test-type',
        targetId: 'target-1',
        targetType: 'document'
      });

      // 直接创建一个不同类型的任务到数据库，绕过 create 的类型验证
      const otherTask = await fastify.task.models.task.create({
        type: 'other-type',
        targetId: 'target-2',
        targetType: 'image',
        status: 'pending'
      });

      const result = await fastify.task.services.list({
        perPage: 10,
        currentPage: 1,
        filter: { type: 'test-type' }
      });

      expect(result.totalCount).to.equal(1);
    });

    it('should filter tasks by status', async () => {
      fastify = await createFastify();
      await fastify.ready();

      await fastify.task.services.create({
        type: 'test-type',
        targetId: 'target-1',
        targetType: 'document'
      });
      const task2 = await fastify.task.services.create({
        type: 'test-type',
        targetId: 'target-2',
        targetType: 'image'
      });
      await task2.update({ status: 'success' });

      const result = await fastify.task.services.list({
        perPage: 10,
        currentPage: 1,
        filter: { status: 'success' }
      });

      expect(result.totalCount).to.equal(1);
    });
  });

  describe('服务功能测试 - cancel', () => {
    it('should cancel task by id', async () => {
      fastify = await createFastify();
      await fastify.ready();

      const created = await fastify.task.services.create({
        type: 'test-type',
        targetId: 'target-1',
        targetType: 'document'
      });

      await fastify.task.services.cancel({ id: created.id });

      const task = await fastify.task.services.detail({ id: created.id });
      expect(task.status).to.equal('canceled');
    });

    it('should not cancel completed task', async () => {
      fastify = await createFastify();
      await fastify.ready();

      const created = await fastify.task.services.create({
        type: 'test-type',
        targetId: 'target-1',
        targetType: 'document'
      });
      await created.update({ status: 'success' });

      await fastify.task.services.cancel({ id: created.id });

      const task = await fastify.task.services.detail({ id: created.id });
      expect(task.status).to.equal('success');
    });
  });

  describe('服务功能测试 - complete', () => {
    it('should complete task with success status', async () => {
      fastify = await createFastify();
      await fastify.ready();

      const created = await fastify.task.services.create({
        type: 'test-type',
        targetId: 'target-1',
        targetType: 'document'
      });

      await fastify.task.services.complete({
        id: created.id,
        status: 'success',
        output: { result: 'done' },
        userId: 'user-1'
      });

      const task = await fastify.task.services.detail({ id: created.id });
      expect(task.status).to.equal('success');
      expect(task.progress).to.equal(100);
    });

    it('should complete task with failed status', async () => {
      fastify = await createFastify();
      await fastify.ready();

      const created = await fastify.task.services.create({
        type: 'test-type',
        targetId: 'target-1',
        targetType: 'document'
      });

      await fastify.task.services.complete({
        id: created.id,
        status: 'failed',
        error: 'Something went wrong',
        userId: 'user-1'
      });

      const task = await fastify.task.services.detail({ id: created.id });
      expect(task.status).to.equal('failed');
    });
  });

  describe('服务功能测试 - retry', () => {
    it('should retry failed task', async () => {
      fastify = await createFastify();
      await fastify.ready();

      const created = await fastify.task.services.create({
        type: 'test-type',
        targetId: 'target-1',
        targetType: 'document'
      });
      await created.update({ status: 'failed' });

      await fastify.task.services.retry({ id: created.id });

      const task = await fastify.task.services.detail({ id: created.id });
      expect(task.status).to.equal('pending');
    });

    it('should throw error when retrying non-failed task', async () => {
      fastify = await createFastify();
      await fastify.ready();

      const created = await fastify.task.services.create({
        type: 'test-type',
        targetId: 'target-1',
        targetType: 'document'
      });

      try {
        await fastify.task.services.retry({ id: created.id });
        throw new Error('Should have thrown');
      } catch (e) {
        expect(e.message).to.include('只有失败或取消的任务允许重试');
      }
    });
  });

  describe('服务功能测试 - resetAll', () => {
    it('should reset all running tasks to pending', async () => {
      fastify = await createFastify();
      await fastify.ready();

      const task1 = await fastify.task.services.create({
        type: 'test-type',
        targetId: 'target-1',
        targetType: 'document'
      });
      const task2 = await fastify.task.services.create({
        type: 'test-type',
        targetId: 'target-2',
        targetType: 'document'
      });
      await task1.update({ status: 'running' });
      await task2.update({ status: 'running' });

      await fastify.task.services.resetAll();

      const result = await fastify.task.services.list({
        perPage: 10,
        currentPage: 1,
        filter: { status: 'pending' }
      });

      expect(result.totalCount).to.equal(2);
    });

    it('should fail stale running tasks by default without retry', async () => {
      fastify = await createFastify({ recoverRunningTaskAfter: 60 * 1000 });
      await fastify.ready();

      const staleTask = await fastify.task.services.create({
        type: 'test-type',
        targetId: 'target-1',
        targetType: 'document'
      });
      const activeTask = await fastify.task.services.create({
        type: 'test-type',
        targetId: 'target-2',
        targetType: 'document'
      });
      await staleTask.update({
        status: 'running',
        startedAt: new Date(Date.now() - 2 * 60 * 1000),
        updatedAt: new Date(Date.now() - 2 * 60 * 1000)
      });
      await activeTask.update({ status: 'running', startedAt: new Date(), updatedAt: new Date() });

      const affectedCount = await fastify.task.services.resetAll({ staleOnly: true });

      const staleUpdated = await fastify.task.services.detail({ id: staleTask.id });
      const activeUpdated = await fastify.task.services.detail({ id: activeTask.id });
      expect(affectedCount).to.equal(1);
      expect(staleUpdated.status).to.equal('failed');
      expect(String(staleUpdated.error || '')).to.match(/超时|无心跳/);
      expect(activeUpdated.status).to.equal('running');
    });

    it('should reschedule with exponential backoff when recoverRunningMaxRetries > 0', async () => {
      fastify = await createFastify({
        recoverRunningTaskAfter: 60 * 1000,
        recoverRunningMaxRetries: 5
      });
      await fastify.ready();

      const staleTask = await fastify.task.services.create({
        type: 'test-type',
        targetId: 'target-backoff',
        targetType: 'document'
      });
      const before = Date.now();
      await staleTask.update({
        status: 'running',
        startedAt: new Date(Date.now() - 2 * 60 * 1000),
        updatedAt: new Date(Date.now() - 2 * 60 * 1000)
      });

      const affectedCount = await fastify.task.services.resetAll({ staleOnly: true });
      const updated = await fastify.task.services.detail({ id: staleTask.id });
      expect(affectedCount).to.equal(1);
      expect(updated.status).to.equal('pending');
      expect(updated.retryCount).to.equal(1);
      expect(new Date(updated.startTime).getTime()).to.be.at.least(before + 60 * 1000);
    });

    it('should fail stale running task after recoverRunningMaxRetries', async () => {
      fastify = await createFastify({
        recoverRunningTaskAfter: 60 * 1000,
        recoverRunningMaxRetries: 1
      });
      await fastify.ready();

      const staleTask = await fastify.task.services.create({
        type: 'test-type',
        targetId: 'target-recover-max',
        targetType: 'document'
      });
      await staleTask.update({
        status: 'running',
        retryCount: 1,
        startedAt: new Date(Date.now() - 2 * 60 * 1000),
        updatedAt: new Date(Date.now() - 2 * 60 * 1000)
      });

      const affectedCount = await fastify.task.services.resetAll({ staleOnly: true });
      const updated = await fastify.task.services.detail({ id: staleTask.id });
      expect(affectedCount).to.equal(1);
      expect(updated.status).to.equal('failed');
      expect(updated.retryCount).to.equal(2);
      expect(String(updated.error || '')).to.match(/超时|无心跳/);
    });

    it('should use per-type recover policy over global default', async () => {
      fastify = await createFastify({
        recoverRunningTaskAfter: 60 * 60 * 1000,
        task: {
          'retry-recover-type': {
            handler: async ({ result }) => result,
            recoverRunningTaskAfter: 60 * 1000,
            recoverRunningMaxRetries: 3
          }
        }
      });
      await fastify.ready();

      const retryTask = await fastify.task.services.create({
        type: 'retry-recover-type',
        targetId: 'target-retry',
        targetType: 'document'
      });
      const longTask = await fastify.task.services.create({
        type: 'test-type',
        targetId: 'target-long',
        targetType: 'document'
      });
      const staleAt = new Date(Date.now() - 5 * 60 * 1000);
      await retryTask.update({ status: 'running', startedAt: staleAt, updatedAt: staleAt });
      await longTask.update({ status: 'running', startedAt: staleAt, updatedAt: staleAt });

      const affectedCount = await fastify.task.services.resetAll({ staleOnly: true });

      const retryUpdated = await fastify.task.services.detail({ id: retryTask.id });
      const longUpdated = await fastify.task.services.detail({ id: longTask.id });
      expect(affectedCount).to.equal(1);
      expect(retryUpdated.status).to.equal('pending');
      expect(retryUpdated.retryCount).to.equal(1);
      expect(longUpdated.status).to.equal('running');
    });

    it('should not recover waiting tasks as stale running', async () => {
      fastify = await createFastify({ recoverRunningTaskAfter: 60 * 1000 });
      await fastify.ready();

      const waitingTask = await fastify.task.services.create({
        type: 'test-type',
        targetId: 'target-waiting',
        targetType: 'document'
      });
      await waitingTask.update({
        status: 'waiting',
        startedAt: new Date(Date.now() - 2 * 60 * 1000),
        updatedAt: new Date(Date.now() - 2 * 60 * 1000)
      });

      const affectedCount = await fastify.task.services.resetAll({ staleOnly: true });
      const updated = await fastify.task.services.detail({ id: waitingTask.id });
      expect(affectedCount).to.equal(0);
      expect(updated.status).to.equal('waiting');
    });

    it('should fail stale running tasks inside runner by default', async () => {
      fastify = await createFastify({ recoverRunningTaskAfter: 60 * 1000, limit: 10 });
      await fastify.ready();

      const staleTask = await fastify.task.services.create({
        type: 'test-type',
        targetId: 'target-stale-runner',
        targetType: 'document',
        runnerType: 'system'
      });
      await staleTask.update({
        status: 'running',
        startedAt: new Date(Date.now() - 5 * 60 * 1000),
        updatedAt: new Date(Date.now() - 5 * 60 * 1000)
      });

      await fastify.task.services.runner();

      const updated = await fastify.task.services.detail({ id: staleTask.id });
      expect(updated.status).to.equal('failed');
    });

    const createRunningSystemTask = async ({ targetId, startedAgo, updatedAgo }) => {
      const task = await fastify.task.services.create({ type: 'test-type', targetId, targetType: 'document', runnerType: 'system' });
      await task.update({ status: 'running', startedAt: new Date(Date.now() - startedAgo), updatedAt: new Date(Date.now() - updatedAgo) });
      return task;
    };

    it('should recover stale running task with retry in runner before task timeout fails it', async () => {
      fastify = await createFastify({ recoverRunningTaskAfter: 30 * 60 * 1000, recoverRunningMaxRetries: 3, limit: 10 });
      await fastify.ready();
      const task = await createRunningSystemTask({ targetId: 'target-recover-first', startedAgo: 90 * 60 * 1000, updatedAgo: 90 * 60 * 1000 });

      await fastify.task.services.runner();

      const updated = await fastify.task.services.detail({ id: task.id });
      expect(updated.status).to.equal('pending');
      expect(updated.retryCount).to.equal(1);
      expect(String(updated.error)).to.include('无心跳');
    });

    it('should recover timed-out heartbeat-lost system task before recoverRunningTaskAfter elapses', async () => {
      fastify = await createFastify({ recoverRunningTaskAfter: 60 * 60 * 1000, recoverRunningMaxRetries: 3, limit: 10 });
      await fastify.ready();
      const task = await createRunningSystemTask({ targetId: 'target-heartbeat-lost', startedAgo: 70 * 60 * 1000, updatedAgo: 10 * 60 * 1000 });

      await fastify.task.services.runner();

      const updated = await fastify.task.services.detail({ id: task.id });
      expect(updated.status).to.equal('pending');
      expect(updated.retryCount).to.equal(1);
      expect(String(updated.error)).to.include('无心跳');
    });

    it('should fail timed-out heartbeat-lost system task when recover retries are exhausted', async () => {
      fastify = await createFastify({ recoverRunningTaskAfter: 60 * 60 * 1000, limit: 10 });
      await fastify.ready();
      const task = await createRunningSystemTask({ targetId: 'target-heartbeat-lost-fail', startedAgo: 70 * 60 * 1000, updatedAgo: 60 * 1000 });

      await fastify.task.services.runner();

      const updated = await fastify.task.services.detail({ id: task.id });
      expect(updated.status).to.equal('failed');
      expect(String(updated.error)).to.include('超时');
    });

    it('should keep heartbeat-lost system task running before task timeout and recover window', async () => {
      fastify = await createFastify({ recoverRunningTaskAfter: 60 * 60 * 1000, recoverRunningMaxRetries: 3, limit: 10 });
      await fastify.ready();
      const task = await createRunningSystemTask({ targetId: 'target-heartbeat-lost-early', startedAgo: 10 * 60 * 1000, updatedAgo: 5 * 60 * 1000 });

      await fastify.task.services.runner();

      expect((await fastify.task.services.detail({ id: task.id })).status).to.equal('running');
    });

    it('should still fail task with live heartbeat after task timeout', async () => {
      fastify = await createFastify({ recoverRunningTaskAfter: 60 * 60 * 1000, recoverRunningMaxRetries: 3, limit: 10 });
      await fastify.ready();
      const task = await createRunningSystemTask({ targetId: 'target-live-timeout', startedAgo: 70 * 60 * 1000, updatedAgo: 0 });

      await fastify.task.services.runner();

      const updated = await fastify.task.services.detail({ id: task.id });
      expect(updated.status).to.equal('failed');
      expect(String(updated.error)).to.include('超过设定的');
    });

    it('should disable stale recovery when recoverRunningTaskAfter is 0 and keep task timeout effective', async () => {
      fastify = await createFastify({ recoverRunningTaskAfter: 0, recoverRunningMaxRetries: 3, limit: 10 });
      await fastify.ready();
      const staleTask = await createRunningSystemTask({ targetId: 'target-disabled', startedAgo: 30 * 60 * 1000, updatedAgo: 30 * 60 * 1000 });
      const timeoutTask = await createRunningSystemTask({ targetId: 'target-disabled-timeout', startedAgo: 70 * 60 * 1000, updatedAgo: 70 * 60 * 1000 });

      expect(await fastify.task.services.resetAll({ staleOnly: true })).to.equal(0);
      await fastify.task.services.runner();

      expect((await fastify.task.services.detail({ id: staleTask.id })).status).to.equal('running');
      const timeoutUpdated = await fastify.task.services.detail({ id: timeoutTask.id });
      expect(timeoutUpdated.status).to.equal('failed');
      expect(String(timeoutUpdated.error)).to.include('超过设定的');
    });

    it('should not recover task whose heartbeat refreshed after candidates were read', async () => {
      fastify = await createFastify({ recoverRunningTaskAfter: 60 * 1000, recoverRunningMaxRetries: 3 });
      await fastify.ready();
      const task = await createRunningSystemTask({ targetId: 'target-heartbeat-race', startedAgo: 5 * 60 * 1000, updatedAgo: 5 * 60 * 1000 });
      const model = fastify.task.models.task;
      const findAll = model.findAll;
      model.findAll = async function (...args) {
        const rows = (await findAll.apply(this, args)).map(row => ({ ...row }));
        model.findAll = findAll;
        const row = await model.findByPk(task.id);
        row.set('updatedAt', new Date());
        row.changed('updatedAt', true);
        await row.save();
        return rows;
      };

      try {
        expect(await fastify.task.services.resetAll({ staleOnly: true })).to.equal(0);
      } finally {
        model.findAll = findAll;
      }
      const updated = await fastify.task.services.detail({ id: task.id });
      expect(updated.status).to.equal('running');
      expect(updated.retryCount || 0).to.equal(0);
    });

    it('should clear recovery error when task finally succeeds', async () => {
      fastify = await createFastify();
      await fastify.ready();
      const task = await fastify.task.services.create({ type: 'test-type', targetId: 'target-clear-error', targetType: 'document' });
      await task.update({ status: 'running', startedAt: new Date(), error: '任务超时：无心跳已超过 60000ms' });

      await fastify.task.services.complete({ id: task.id, status: 'success', output: { ok: true } });

      const updated = await fastify.task.services.detail({ id: task.id });
      expect(updated.status).to.equal('success');
      expect(updated.error).to.equal(null);
    });

    it('should apply recover policy declared on task appended under a namespace', async () => {
      fastify = await createFastify({ recoverRunningTaskAfter: 60 * 60 * 1000 });
      await fastify.ready();
      await fastify.task.services.append({
        name: 'ext',
        tasks: {
          'recover-job': { handler: async ({ result }) => result, recoverRunningTaskAfter: 60 * 1000, recoverRunningMaxRetries: 2 }
        }
      });
      const task = await fastify.task.services.create({ type: 'ext.recover-job', targetId: 'target-ns', targetType: 'document' });
      const staleAt = new Date(Date.now() - 5 * 60 * 1000);
      await task.update({ status: 'running', startedAt: staleAt, updatedAt: staleAt });

      expect(await fastify.task.services.resetAll({ staleOnly: true })).to.equal(1);
      const updated = await fastify.task.services.detail({ id: task.id });
      expect(updated.status).to.equal('pending');
      expect(updated.retryCount).to.equal(1);
      expect(String(updated.error)).to.include('1/2');
    });
  });

  describe('服务功能测试 - return false 进入 waiting', () => {
    it('should move bare return false tasks to waiting instead of stuck running', async () => {
      fastify = await createFastify();
      await fastify.ready();

      const task = await fastify.task.services.create({
        type: 'wait-false-type',
        targetId: 'target-wait-false',
        targetType: 'document',
        runnerType: 'system'
      });

      const claimed = await fastify.task.services.claimTask(task);
      expect(claimed).to.exist;
      await fastify.task.services.processSystemTask(claimed, { claimed: true });

      const updated = await fastify.task.services.detail({ id: task.id });
      expect(updated.status).to.equal('waiting');
    });
  });

  describe('服务功能测试 - log', () => {
    it('should add log to task', async () => {
      fastify = await createFastify();
      await fastify.ready();

      const created = await fastify.task.services.create({
        type: 'test-type',
        targetId: 'target-1',
        targetType: 'document'
      });

      await fastify.task.services.log({
        taskId: created.id,
        message: 'Test log message',
        data: { key: 'value' }
      });

      const task = await fastify.task.services.detail({ id: created.id });
      expect((await fastify.task.services.listLogs({ taskId: task.id })).pageData).to.exist;
      expect((await fastify.task.services.listLogs({ taskId: task.id })).pageData[0].message).to.equal('Test log message');
    });
  });

  describe('边界情况测试', () => {
    it('should handle null input gracefully', async () => {
      fastify = await createFastify();
      await fastify.ready();

      const task = await fastify.task.services.create({
        type: 'test-type',
        targetId: 'target-1',
        targetType: 'document',
        input: null
      });

      expect(task).to.exist;
      expect(task.input).to.be.null;
    });

    it('should handle empty input object', async () => {
      fastify = await createFastify();
      await fastify.ready();

      const task = await fastify.task.services.create({
        type: 'test-type',
        targetId: 'target-1',
        targetType: 'document',
        input: {}
      });

      expect(task).to.exist;
      expect(task.input).to.deep.equal({});
    });
  });
});
