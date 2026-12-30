import { after, test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { ErrorCode, JsStore } from '../index.js';

const root = mkdtempSync(join(tmpdir(), 'chronicle-numbers-'));
const store = JsStore.create({ path: join(root, 'store') });
after(() => {
  store.close();
  rmSync(root, { recursive: true, force: true });
});

const items = Array.from({ length: 5 }, (_, n) => ({ n, s: 'a' }));
store.registerState({ id: 'log', strategy: 'append_log' });
for (const item of items) store.appendToStateJson('log', item);
for (let i = 0; i < 6; i++) store.appendJson('note', i);
store.registerStateFieldIndex('log', '/n', 'number');
store.registerStateFieldIndex('log', '/s', 'string');

const json = (buffer) => JSON.parse(buffer.toString('utf8'));
const head = store.currentSequence();
const all = store.query({}).map((r) => r.sequence);

// Each checked argument, with a call that passes it.
const refusing = {
  'query limit': ['limit', (n) => store.query({ limit: n })],
  'query limit with types': ['limit', (n) => store.query({ types: ['note'], limit: n })],
  'query offset': ['offset', (n) => store.query({ offset: n })],
  'query fromSequence': ['fromSequence', (n) => store.query({ fromSequence: n })],
  'query toSequence': ['toSequence', (n) => store.query({ toSequence: n })],
  'getStateSlice offset': ['offset', (n) => store.getStateSlice('log', n, 2)],
  'getStateSlice limit': ['limit', (n) => store.getStateSlice('log', 0, n)],
  'getStateTail count': ['count', (n) => store.getStateTail('log', n)],
  'redactStateItems start': ['start', (n) => store.redactStateItems('log', n, 5)],
  'redactStateItems end': ['end', (n) => store.redactStateItems('log', 0, n)],
  'queryStateIndexRange limit': ['limit', (n) => store.queryStateIndexRange('log', '/n', { limit: n })],
  'queryStateIndexRange offset': ['offset', (n) => store.queryStateIndexRange('log', '/n', { offset: n })],
  'queryStateIndexEq limit': ['limit', (n) => store.queryStateIndexEq('log', '/s', 'a', { limit: n })],
  'queryStateIndexEq offset': ['offset', (n) => store.queryStateIndexEq('log', '/s', 'a', { offset: n })],
};

const refuses = (call, name) => assert.throws(call, (error) => {
  assert.equal(error.code, ErrorCode.InvalidOperation);
  assert.ok(error.message.startsWith(`Invalid ${name}: `), error.message);
  return true;
});

for (const [title, [name, call]] of Object.entries(refusing)) {
  test(`${title}: a number that isn't whole and zero or more throws, naming it, and changes nothing`, () => {
    for (const n of [-1, -(2 ** 40), 1.5, -0.5, NaN, Infinity, -Infinity]) refuses(() => call(n), name);
    assert.equal(store.currentSequence(), head);
    assert.deepEqual(store.getStateJson('log'), items);
  });
}

test('The message names the argument and gives the number', () => {
  for (const n of [-1, 1.5, NaN, Infinity, -Infinity]) {
    assert.throws(() => store.query({ limit: n }), { message: `Invalid limit: ${n} is not a whole number of zero or more` });
  }
  assert.throws(() => store.getStateItemJson('log', -0.5), { message: 'Invalid index: -0.5 is not a whole number' });
});

test('A negative item index reads as null, as one past the end does, and one that is not whole throws', () => {
  assert.equal(store.getStateItemJson('log', -1), null);
  assert.deepEqual(store.getStateItemsJson('log', [-1, 1, 5]), [null, items[1], null]);
  for (const n of [1.5, -0.5, NaN, Infinity, -Infinity]) {
    refuses(() => store.getStateItemJson('log', n), 'index');
    refuses(() => store.getStateItemsJson('log', [0, n]), 'ordinals[1]');
  }
});

for (const large of [2 ** 31 - 1, 2 ** 32 + 1, 1e15, Number.MAX_SAFE_INTEGER, 2 ** 62, 1e300]) {
  test(`A limit of ${large} means all, and an offset of ${large} skips all`, () => {
    assert.deepEqual(store.query({ limit: large }).map((r) => r.sequence), all);
    assert.equal(store.query({ types: ['note'], limit: large }).length, 6);
    assert.equal(store.query({ limit: large, offset: 2 }).length, all.length - 2);
    assert.deepEqual(store.query({ offset: large }), []);
    assert.deepEqual(store.query({ fromSequence: large }), []);
    assert.deepEqual(store.query({ toSequence: large }).map((r) => r.sequence), all);
    assert.deepEqual(json(store.getStateSlice('log', 1, large)), items.slice(1));
    assert.deepEqual(json(store.getStateSlice('log', large, large)), []);
    assert.deepEqual(json(store.getStateTail('log', large)), items);
    assert.equal(store.getStateItemJson('log', large), null);
    assert.deepEqual(store.getStateItemsJson('log', [large, 4]), [null, items[4]]);
    assert.deepEqual(store.queryStateIndexRange('log', '/n', { limit: large }), [0, 1, 2, 3, 4]);
    assert.deepEqual(store.queryStateIndexRange('log', '/n', { offset: large }), []);
    assert.deepEqual(store.queryStateIndexEq('log', '/s', 'a', { limit: large }), [0, 1, 2, 3, 4]);
    assert.deepEqual(store.queryStateIndexEq('log', '/s', 'a', { offset: large }), []);
  });
}

test('Zero is a number like any other', () => {
  assert.deepEqual(store.query({ limit: 0 }), []);
  assert.deepEqual(store.query({ limit: -0 }), []);
  assert.deepEqual(json(store.getStateSlice('log', 0, 0)), []);
  assert.deepEqual(json(store.getStateTail('log', 0)), []);
  assert.deepEqual(store.queryStateIndexRange('log', '/n', { limit: 0 }), []);
  assert.deepEqual(store.queryStateIndexEq('log', '/s', 'a', { limit: 0 }), []);
  assert.deepEqual(store.getStateItemJson('log', -0), items[0]);
});

test('A query whose sequences are reversed finds nothing', () => {
  assert.deepEqual(store.query({ fromSequence: 5, toSequence: 2 }), []);
  assert.deepEqual(store.query({ fromSequence: 5, toSequence: 2, reverse: true }), []);
});

// Last, because it adds records.
test('A redaction whose end is past the last item redacts to the end', () => {
  for (const [i, end] of [6, Number.MAX_SAFE_INTEGER, 1e300].entries()) {
    const id = `redacted-${i}`;
    store.registerState({ id, strategy: 'append_log' });
    for (const item of items) store.appendToStateJson(id, item);
    store.redactStateItems(id, 2, end);
    assert.deepEqual(store.getStateJson(id), items.slice(0, 2));
  }
});
