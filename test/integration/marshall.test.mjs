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
  await tasks.updateOne({ _id: 'reclaimed' }, { $set: { start: new Date(Date.now() - 10 * 60_000) } });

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