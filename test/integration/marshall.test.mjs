import assert from 'node:assert/strict';
import { after, before, test } from 'node:test';
import { MongoClient } from 'mongodb';
import { MongoMemoryServer } from 'mongodb-memory-server';
import { createMarshall } from '../../src/marshall.mjs';

let server, client, tasks, Marshall;

before(async () => {
  server = await MongoMemoryServer.create();
  client = await MongoClient.connect(server.getUri());
  tasks = client.db('isolated_marshall').collection('tasks');
  Marshall = createMarshall({ coll: { tasks } });
});

after(async () => {
  await client?.close();
  await server?.stop();
});

test('a run whose lock timed out cannot complete, fail or abort the run that reclaimed it', async () => {
  const stale = new Marshall('reclaimed');
  stale.timeout(1);
  assert.equal((await stale.start()).started, true);
  const expiredAt = new Date(Date.now() - 10 * 60_000);
  await tasks.updateOne({ _id: 'reclaimed' }, { $set: { start: expiredAt, heartbeatAt: expiredAt } });

  const successor = new Marshall('reclaimed');
  successor.timeout(1);
  assert.equal((await successor.start()).started, true);
  const owned = await tasks.findOne({ _id: 'reclaimed' });

  await stale.finish();
  await stale.abort();
  await stale.error(new Error('late failure'));
  assert.deepEqual(await tasks.findOne({ _id: 'reclaimed' }), owned);

  await successor.finish();
  assert.equal((await tasks.findOne({ _id: 'reclaimed' })).status, Marshall.Status.Completed);
});

test('a live heartbeat prevents reclaiming a task with an old start timestamp', async () => {
  const owner = new Marshall('heartbeat');
  owner.timeout(1);
  assert.equal((await owner.start()).started, true);
  await tasks.updateOne({ _id: 'heartbeat' }, { $set: { start: new Date(Date.now() - 10 * 60_000) } });
  assert.equal(await Marshall.isTimedOut('heartbeat'), false);

  const peer = new Marshall('heartbeat');
  peer.timeout(1);
  assert.equal((await peer.start()).status, Marshall.Status.AlreadyRunning);
  const previousHeartbeat = (await tasks.findOne({ _id: 'heartbeat' })).heartbeatAt;
  assert.equal(await owner.renew(), true);
  const renewed = await tasks.findOne({ _id: 'heartbeat' });
  assert.ok(renewed.heartbeatAt > previousHeartbeat);
  assert.equal(await Marshall.isTimedOut('heartbeat'), false);

  const expiredAt = new Date(Date.now() - 10 * 60_000);
  await tasks.updateOne({ _id: 'heartbeat' }, { $set: { heartbeatAt: expiredAt } });
  assert.equal(await Marshall.isTimedOut('heartbeat'), true);
  assert.equal((await peer.start()).started, true);

  await owner.finish();
  await peer.finish();
});

test('a failed renewal aborts the owner lockLostSignal after a peer reclaims the lock', async () => {
  const owner = new Marshall('lost-heartbeat');
  owner.timeout(1);
  assert.equal((await owner.start()).started, true);
  const expiredAt = new Date(Date.now() - 10 * 60_000);
  await tasks.updateOne({ _id: 'lost-heartbeat' }, { $set: { heartbeatAt: expiredAt } });

  const successor = new Marshall('lost-heartbeat');
  successor.timeout(1);
  assert.equal((await successor.start()).started, true);
  assert.equal(owner.lockLostSignal.aborted, false);

  assert.equal(await owner.renew(), false);
  assert.equal(owner.lockLostSignal.aborted, true);
  assert.equal(owner.lockLostSignal.reason.code, 'MARSHALL_LOCK_LOST');

  await successor.finish();
});

test('legacy started tasks without heartbeatAt still time out from start', async () => {
  const id = 'legacy-heartbeat';
  await tasks.insertOne({
    _id: id,
    status: Marshall.Status.Started,
    start: new Date(Date.now() - 10 * 60_000),
    timeout: 1,
    runId: 'legacy-run',
  });
  assert.equal(await Marshall.isTimedOut(id), true);

  const replacement = new Marshall(id);
  replacement.timeout(1);
  assert.equal((await replacement.start()).started, true);
  await replacement.finish();
});