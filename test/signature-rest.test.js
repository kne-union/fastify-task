const { expect } = require('chai');
const sinon = require('sinon');
const path = require('node:path');
const crypto = require('node:crypto');
const { createTestContext } = require('./helpers/context');

describe('@kne/fastify-task - signatures and rest endpoints', function () {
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

  describe('签名验证测试 - processNext', () => {
    it('should pass with valid signature when secret is set', async () => {
      fastify = await createFastify();
      await fastify.ready();

      const secret = 'test-secret-key';
      const created = await fastify.task.services.create({
        type: 'test-type',
        targetId: 'target-1',
        targetType: 'document'
      });
      await created.update({ status: 'waiting', context: { secret } });

      const resultStr = JSON.stringify({ code: 0, data: { result: 'done' } });
      const dataToSign = `${created.id}|${resultStr}`;
      const hmac = crypto.createHmac('sha256', secret);
      hmac.update(dataToSign);
      const signature = hmac.digest('hex');

      await fastify.task.services.processNext({
        id: created.id,
        signature,
        result: resultStr
      });

      const task = await fastify.task.services.detail({ id: created.id });
      expect(task.status).to.equal('success');
    });

    it('should fail with invalid signature when secret is set', async () => {
      fastify = await createFastify();
      await fastify.ready();

      const secret = 'test-secret-key';
      const created = await fastify.task.services.create({
        type: 'test-type',
        targetId: 'target-1',
        targetType: 'document'
      });
      await created.update({ status: 'waiting', context: { secret } });

      const resultStr = JSON.stringify({ code: 0, data: { result: 'done' } });

      try {
        await fastify.task.services.processNext({
          id: created.id,
          signature: 'invalid-signature',
          result: resultStr
        });
        throw new Error('Should have thrown');
      } catch (e) {
        expect(e.message).to.equal('签名验证失败');
      }
    });

    it('should pass without signature when secret is not set', async () => {
      fastify = await createFastify();
      await fastify.ready();

      const created = await fastify.task.services.create({
        type: 'test-type',
        targetId: 'target-1',
        targetType: 'document'
      });
      await created.update({ status: 'waiting' });

      const resultStr = JSON.stringify({ code: 0, data: { result: 'done' } });

      await fastify.task.services.processNext({
        id: created.id,
        result: resultStr
      });

      const task = await fastify.task.services.detail({ id: created.id });
      expect(task.status).to.equal('success');
    });
  });

  describe('签名验证测试 - logWithSignature', () => {
    it('should pass with valid signature when secret is set', async () => {
      fastify = await createFastify();
      await fastify.ready();

      const secret = 'test-secret-key';
      const created = await fastify.task.services.create({
        type: 'test-type',
        targetId: 'target-1',
        targetType: 'document'
      });
      await created.update({ context: { secret } });

      const data = { key: 'value' };
      const message = 'Test log';
      const dataStr = JSON.stringify({ data, message });
      const dataToSign = `${created.id}|${dataStr}`;
      const hmac = crypto.createHmac('sha256', secret);
      hmac.update(dataToSign);
      const signature = hmac.digest('hex');

      await fastify.task.services.logWithSignature({
        id: created.id,
        data,
        message,
        signature
      });

      const task = await fastify.task.services.detail({ id: created.id });
      expect((await fastify.task.services.listLogs({ taskId: task.id })).pageData).to.exist;
      expect((await fastify.task.services.listLogs({ taskId: task.id })).pageData[0].message).to.equal('Test log');
    });

    it('should fail with invalid signature when secret is set', async () => {
      fastify = await createFastify();
      await fastify.ready();

      const secret = 'test-secret-key';
      const created = await fastify.task.services.create({
        type: 'test-type',
        targetId: 'target-1',
        targetType: 'document'
      });
      await created.update({ context: { secret } });

      try {
        await fastify.task.services.logWithSignature({
          id: created.id,
          data: { key: 'value' },
          message: 'Test log',
          signature: 'invalid-signature'
        });
        throw new Error('Should have thrown');
      } catch (e) {
        expect(e.message).to.equal('签名验证失败');
      }
    });

    it('should pass without signature when secret is not set', async () => {
      fastify = await createFastify();
      await fastify.ready();

      const created = await fastify.task.services.create({
        type: 'test-type',
        targetId: 'target-1',
        targetType: 'document'
      });

      await fastify.task.services.logWithSignature({
        id: created.id,
        data: { key: 'value' },
        message: 'Test log'
      });

      const task = await fastify.task.services.detail({ id: created.id });
      expect((await fastify.task.services.listLogs({ taskId: task.id })).pageData).to.exist;
      expect((await fastify.task.services.listLogs({ taskId: task.id })).pageData[0].message).to.equal('Test log');
    });
  });

  describe('签名验证测试 - callbackWithSignature', () => {
    it('should pass with valid signature when secret is set', async () => {
      fastify = await createFastify();
      await fastify.ready();

      const secret = 'test-secret-key';
      const created = await fastify.task.services.create({
        type: 'test-type',
        targetId: 'target-1',
        targetType: 'document'
      });
      await created.update({ context: { secret } });

      const code = 0;
      const data = { result: 'done' };
      const message = 'Success';
      const resultStr = JSON.stringify({ code, data, message });
      const dataToSign = `${created.id}|${resultStr}`;
      const hmac = crypto.createHmac('sha256', secret);
      hmac.update(dataToSign);
      const signature = hmac.digest('hex');

      await fastify.task.services.callbackWithSignature({
        id: created.id,
        code,
        data,
        message,
        signature
      });

      const task = await fastify.task.services.detail({ id: created.id });
      expect(task.status).to.equal('success');
    });

    it('should fail with invalid signature when secret is set', async () => {
      fastify = await createFastify();
      await fastify.ready();

      const secret = 'test-secret-key';
      const created = await fastify.task.services.create({
        type: 'test-type',
        targetId: 'target-1',
        targetType: 'document'
      });
      await created.update({ context: { secret } });

      try {
        await fastify.task.services.callbackWithSignature({
          id: created.id,
          code: 0,
          data: { result: 'done' },
          message: 'Success',
          signature: 'invalid-signature'
        });
        throw new Error('Should have thrown');
      } catch (e) {
        expect(e.message).to.equal('签名验证失败');
      }
    });

    it('should pass without signature when secret is not set', async () => {
      fastify = await createFastify();
      await fastify.ready();

      const created = await fastify.task.services.create({
        type: 'test-type',
        targetId: 'target-1',
        targetType: 'document'
      });

      await fastify.task.services.callbackWithSignature({
        id: created.id,
        code: 0,
        data: { result: 'done' },
        message: 'Success'
      });

      const task = await fastify.task.services.detail({ id: created.id });
      expect(task.status).to.equal('success');
    });
  });

  describe('内部调用测试 - log/callback', () => {
    it('log should work without signature even when secret is set', async () => {
      fastify = await createFastify();
      await fastify.ready();

      const secret = 'test-secret-key';
      const created = await fastify.task.services.create({
        type: 'test-type',
        targetId: 'target-1',
        targetType: 'document'
      });
      await created.update({ context: { secret } });

      await fastify.task.services.log({
        id: created.id,
        data: { key: 'value' },
        message: 'Test log'
      });

      const task = await fastify.task.services.detail({ id: created.id });
      expect((await fastify.task.services.listLogs({ taskId: task.id })).pageData).to.exist;
      expect((await fastify.task.services.listLogs({ taskId: task.id })).pageData[0].message).to.equal('Test log');
    });

    it('callback should work without signature even when secret is set', async () => {
      fastify = await createFastify();
      await fastify.ready();

      const secret = 'test-secret-key';
      const created = await fastify.task.services.create({
        type: 'test-type',
        targetId: 'target-1',
        targetType: 'document'
      });
      await created.update({ context: { secret } });

      await fastify.task.services.callback({
        id: created.id,
        code: 0,
        data: { result: 'done' },
        message: 'Success'
      });

      const task = await fastify.task.services.detail({ id: created.id });
      expect(task.status).to.equal('success');
    });
  });

  describe('REST 接口集成测试', () => {
    it('POST /create should create task and return id', async () => {
      fastify = await createFastify();
      await fastify.ready();

      const response = await fastify.inject({
        method: 'POST',
        url: '/api/task/create',
        payload: {
          type: 'test-type',
          targetId: 'target-1',
          targetType: 'document'
        }
      });
      expect(response.statusCode).to.equal(200);
      const body = JSON.parse(response.payload);
      expect(body).to.have.property('id');
    });

    it('POST /complete should complete task', async () => {
      fastify = await createFastify();
      await fastify.ready();

      const created = await fastify.task.services.create({
        type: 'test-type',
        targetId: 'target-1',
        targetType: 'document',
        runnerType: 'manual'
      });

      const response = await fastify.inject({
        method: 'POST',
        url: '/api/task/complete',
        payload: {
          id: created.id,
          status: 'success',
          output: { result: 'done' }
        }
      });
      expect(response.statusCode).to.equal(200);
    });

    it('POST /complete failed should ignore undeclared fields such as context.secret', async () => {
      fastify = await createFastify();
      await fastify.ready();

      const created = await fastify.task.services.create({
        type: 'test-type',
        targetId: 'target-1',
        targetType: 'document',
        runnerType: 'manual',
        context: { secret: 'origin-secret' }
      });

      const response = await fastify.inject({
        method: 'POST',
        url: '/api/task/complete',
        payload: {
          id: created.id,
          status: 'failed',
          error: '人工失败',
          msg: '失败说明',
          context: { secret: 'attacker-secret' },
          userId: 'attacker',
          targetId: 'other-target',
          completedUserId: 'attacker'
        }
      });
      expect(response.statusCode).to.equal(200);

      const task = await fastify.task.services.detail({ id: created.id });
      expect(task.status).to.equal('failed');
      expect(task.error).to.equal('人工失败');
      expect(task.msg).to.equal('失败说明');
      expect(task.context).to.deep.equal({ secret: 'origin-secret' });
      expect(task.userId).to.not.equal('attacker');
      expect(task.targetId).to.equal('target-1');
      expect(task.completedUserId).to.not.equal('attacker');
    });

    it('POST /complete success should still save output', async () => {
      fastify = await createFastify();
      await fastify.ready();

      const created = await fastify.task.services.create({
        type: 'test-type',
        targetId: 'target-1',
        targetType: 'document',
        runnerType: 'manual'
      });

      const response = await fastify.inject({
        method: 'POST',
        url: '/api/task/complete',
        payload: { id: created.id, status: 'success', output: { result: 'done' } }
      });
      expect(response.statusCode).to.equal(200);

      const task = await fastify.task.services.detail({ id: created.id });
      expect(task.status).to.equal('success');
      expect(task.output).to.deep.equal({ result: 'done' });
    });

    it('POST /retry should retry task via REST', async () => {
      fastify = await createFastify();
      await fastify.ready();

      const created = await fastify.task.services.create({
        type: 'test-type',
        targetId: 'target-1',
        targetType: 'document'
      });
      await created.update({ status: 'failed' });

      const response = await fastify.inject({
        method: 'POST',
        url: '/api/task/retry',
        payload: { id: created.id }
      });
      expect(response.statusCode).to.equal(200);

      const task = await fastify.task.services.detail({ id: created.id });
      expect(task.status).to.equal('pending');
    });

    it('POST /next should process next', async () => {
      fastify = await createFastify();
      await fastify.ready();

      const created = await fastify.task.services.create({
        type: 'test-type',
        targetId: 'target-1',
        targetType: 'document'
      });
      await created.update({ status: 'waiting', context: {} });

      const resultStr = JSON.stringify({ code: 0, data: { result: 'done' } });
      const response = await fastify.inject({
        method: 'POST',
        url: '/api/task/next',
        payload: { id: created.id, result: resultStr }
      });
      expect(response.statusCode).to.equal(200);
    });

    it('POST /log should record log with signature via REST', async () => {
      fastify = await createFastify();
      await fastify.ready();

      const created = await fastify.task.services.create({
        type: 'test-type',
        targetId: 'target-1',
        targetType: 'document'
      });

      const response = await fastify.inject({
        method: 'POST',
        url: '/api/task/log',
        payload: { id: created.id, message: 'test log', data: { key: 'value' } }
      });
      expect(response.statusCode).to.equal(200);

      const task = await fastify.task.services.detail({ id: created.id });
      expect((await fastify.task.services.listLogs({ taskId: task.id })).pageData).to.exist;
    });

    it('GET /logs should return logs of the given task only, newest first', async () => {
      fastify = await createFastify();
      await fastify.ready();

      const created = await fastify.task.services.create({ type: 'test-type', targetId: 'target-1', targetType: 'document' });
      const other = await fastify.task.services.create({ type: 'test-type', targetId: 'target-2', targetType: 'document' });
      await fastify.task.services.log({ taskId: created.id, message: 'first', data: { step: 1 } });
      await fastify.task.services.log({ taskId: created.id, message: 'second' });
      await fastify.task.services.log({ taskId: other.id, message: 'other' });

      const response = await fastify.inject({ method: 'GET', url: `/api/task/logs?taskId=${created.id}` });
      expect(response.statusCode).to.equal(200);
      const body = JSON.parse(response.body);
      expect(body.totalCount).to.equal(2);
      expect(body.pageData.map(item => item.message)).to.deep.equal(['second', 'first']);
      expect(body.pageData[1].data).to.deep.equal({ step: 1 });

      const missing = await fastify.inject({ method: 'GET', url: '/api/task/logs' });
      expect(missing.statusCode).to.equal(400);
    });

    it('GET /list should not return output and error, GET /detail returns them', async () => {
      fastify = await createFastify();
      await fastify.ready();

      const created = await fastify.task.services.create({ type: 'test-type', targetId: 'target-1', targetType: 'document', input: { name: 'n' } });
      await fastify.task.services.complete({ id: created.id, status: 'failed', error: '人工失败' });
      const succeeded = await fastify.task.services.create({ type: 'test-type', targetId: 'target-2', targetType: 'document' });
      await fastify.task.services.complete({ id: succeeded.id, status: 'success', output: { ok: true } });

      const listBody = JSON.parse((await fastify.inject({ method: 'GET', url: '/api/task/list' })).body);
      expect(listBody.totalCount).to.equal(2);
      listBody.pageData.forEach(item => {
        expect(item).to.not.have.property('output');
        expect(item).to.not.have.property('error');
      });
      expect(listBody.pageData.find(item => String(item.id) === String(created.id)).input).to.deep.equal({ name: 'n' });

      const serviceList = await fastify.task.services.list({});
      expect(serviceList.pageData.find(item => String(item.id) === String(succeeded.id)).output).to.deep.equal({ ok: true });

      const failedDetail = JSON.parse((await fastify.inject({ method: 'GET', url: `/api/task/detail?id=${created.id}` })).body);
      expect(failedDetail.status).to.equal('failed');
      expect(failedDetail.error).to.equal('人工失败');
      const successDetail = JSON.parse((await fastify.inject({ method: 'GET', url: `/api/task/detail?id=${succeeded.id}` })).body);
      expect(successDetail.output).to.deep.equal({ ok: true });

      const missing = await fastify.inject({ method: 'GET', url: '/api/task/detail' });
      expect(missing.statusCode).to.equal(400);
    });

    it('POST /callback should process callback with signature via REST', async () => {
      fastify = await createFastify();
      await fastify.ready();

      const created = await fastify.task.services.create({
        type: 'test-type',
        targetId: 'target-1',
        targetType: 'document'
      });

      const response = await fastify.inject({
        method: 'POST',
        url: '/api/task/callback',
        payload: { id: created.id, code: 0, data: { result: 'done' }, message: 'Success' }
      });
      expect(response.statusCode).to.equal(200);

      const task = await fastify.task.services.detail({ id: created.id });
      expect(task.status).to.equal('success');
    });

    it('POST /callback should accept taskId from query', async () => {
      fastify = await createFastify();
      await fastify.ready();

      const created = await fastify.task.services.create({
        type: 'test-type',
        targetId: 'target-1',
        targetType: 'document'
      });

      const response = await fastify.inject({
        method: 'POST',
        url: `/api/task/callback?taskId=${created.id}`,
        payload: { code: 0, data: { result: 'done' }, message: 'Success' }
      });
      expect(response.statusCode).to.equal(200);

      const task = await fastify.task.services.detail({ id: created.id });
      expect(task.status).to.equal('success');
    });

    it('POST /callback should reject callback for canceled task without overwriting it', async () => {
      fastify = await createFastify();
      await fastify.ready();

      const created = await fastify.task.services.create({
        type: 'test-type',
        targetId: 'target-1',
        targetType: 'document'
      });
      await created.update({ status: 'canceled' });

      const response = await fastify.inject({
        method: 'POST',
        url: '/api/task/callback',
        payload: { id: created.id, code: 0, data: { result: 'done' }, message: 'Success' }
      });
      expect(response.statusCode).to.equal(409);

      const task = await fastify.task.services.detail({ id: created.id });
      expect(task.status).to.equal('canceled');
    });

    it('POST /cancel should cancel task by id via REST', async () => {
      fastify = await createFastify();
      await fastify.ready();

      const created = await fastify.task.services.create({
        type: 'test-type',
        targetId: 'target-1',
        targetType: 'document'
      });

      const response = await fastify.inject({
        method: 'POST',
        url: '/api/task/cancel',
        payload: { id: created.id }
      });
      expect(response.statusCode).to.equal(200);
    });
  });

  describe('processNext 错误路径测试', () => {
    it('should fail task when processNext receives non-zero code', async () => {
      fastify = await createFastify();
      await fastify.ready();

      const created = await fastify.task.services.create({
        type: 'test-type',
        targetId: 'target-1',
        targetType: 'document'
      });
      await created.update({ status: 'waiting', context: {} });

      const resultStr = JSON.stringify({ code: 1, message: 'External error' });
      await fastify.task.services.processNext({
        id: created.id,
        result: resultStr
      });

      const task = await fastify.task.services.detail({ id: created.id });
      expect(task.status).to.equal('failed');
    });

    it('should fail waiting task when processNext receives invalid JSON', async () => {
      fastify = await createFastify();
      await fastify.ready();

      const created = await fastify.task.services.create({
        type: 'test-type',
        targetId: 'target-1',
        targetType: 'document'
      });
      await created.update({ status: 'waiting', context: {} });

      try {
        await fastify.task.services.processNext({
          id: created.id,
          result: '{invalid-json'
        });
        throw new Error('Should have thrown');
      } catch (e) {
        expect(e.message).to.include('JSON');
      }

      const task = await fastify.task.services.detail({ id: created.id });
      expect(task.status).to.equal('failed');
    });
  });

  describe('processNext 非等待状态测试', () => {
    it('should throw error when processNext is called on non-waiting task', async () => {
      fastify = await createFastify();
      await fastify.ready();

      const created = await fastify.task.services.create({
        type: 'test-type',
        targetId: 'target-1',
        targetType: 'document'
      });

      try {
        await fastify.task.services.processNext({
          id: created.id,
          result: JSON.stringify({ code: 0, data: {} })
        });
        throw new Error('Should have thrown');
      } catch (e) {
        expect(e.message).to.equal('当前任务状态不允许执行Next操作');
      }
    });
  });

  describe('processNext 无 secret 验证测试', () => {
    it('should processNext without signature when context has no secret', async () => {
      fastify = await createFastify();
      await fastify.ready();

      const created = await fastify.task.services.create({
        type: 'test-type',
        targetId: 'target-1',
        targetType: 'document'
      });
      await created.update({ status: 'waiting', context: {} });

      const resultStr = JSON.stringify({ code: 0, data: { result: 'done' } });

      await fastify.task.services.processNext({
        id: created.id,
        result: resultStr
      });

      const task = await fastify.task.services.detail({ id: created.id });
      expect(task.status).to.equal('success');
    });
  });

  describe('callback 非0 code 测试', () => {
    it('should complete with failed status when callback code is non-zero', async () => {
      fastify = await createFastify();
      await fastify.ready();

      const created = await fastify.task.services.create({
        type: 'test-type',
        targetId: 'target-1',
        targetType: 'document'
      });

      await fastify.task.services.callback({
        id: created.id,
        code: 1,
        data: null,
        message: 'Error occurred'
      });

      const task = await fastify.task.services.detail({ id: created.id });
      expect(task.status).to.equal('failed');
    });
  });
});
