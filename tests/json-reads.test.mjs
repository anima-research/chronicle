import assert from 'node:assert/strict';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { after, test } from 'node:test';
import { ErrorCode, JsStore } from '../index.js';

// A JSON read parses a long array a page of about 4 MiB at a time.
const dir = mkdtempSync(join(tmpdir(), 'chronicle-json-reads-'));
const store = JsStore.openOrCreate({ path: join(dir, 'store') });
after(() => {
  store.close();
  rmSync(dir, { recursive: true, force: true });
});
store.registerState({ id: 'log', strategy: 'append_log' });
store.registerState({ id: 'slot', strategy: 'snapshot' });

const row = (n) => ({
  n, half: n / 2, none: null, yes: true, empty: [{}, []], text: `${n} "quoted" \\ \n é 漢字 😀 ` + 'x'.repeat(2000),
  2: 'two', 1: 'one', nested: { b: { d: [1, [2]] }, a: -0.5 },
});
const parsed = (id) => JSON.parse(store.getState(id).toString('utf8'));

test('a list of several pages reads as one array, now and at an earlier sequence', () => {
  const rows = Array.from({ length: 6000 }, (_, n) => row(n));
  store.appendManyToStateJson('log', rows);
  const before = store.currentSequence();
  // One item longer than a page, then a short one.
  store.appendManyToStateJson('log', [{ long: 'é'.repeat(3 << 20) }, 'last']);
  assert.ok(store.getState('log').length > 4 * (4 << 20), 'premise: the list is longer than several pages');
  const read = store.getStateJson('log');
  assert.ok(Array.isArray(read));
  assert.equal(read.length, rows.length + 2);
  assert.deepEqual(read, parsed('log'));
  assert.deepEqual(read.slice(0, rows.length), rows);
  assert.deepEqual(Object.keys(read[3]), Object.keys(row(3)));
  assert.deepEqual(store.getStateJsonAt('log', before), rows);
  assert.deepEqual(store.getStateItemsJson('log', [-1, 5999, 6001, 6002]), [null, rows[5999], 'last', null]);
});

test('a long value of any shape reads as JSON.parse reads it', () => {
  const rows = Array.from({ length: 3000 }, (_, n) => row(n));
  for (const value of [rows, { rows, after: 1 }, 'é'.repeat(5 << 20)]) {
    store.setState('slot', Buffer.from(JSON.stringify(value)));
    assert.deepEqual(store.getStateJson('slot'), value);
  }
  store.setState('slot', Buffer.from(` [ ${JSON.stringify(rows).slice(1, -1)} , 7 ] `));
  assert.deepEqual(store.getStateJson('slot'), [...rows, 7]);
});

test("a long value that isn't JSON throws the store's error", () => {
  for (const end of ['x]', ',]', '']) {
    store.setState('slot', Buffer.from(JSON.stringify(Array(3000).fill(row(0))).slice(0, -1) + end));
    assert.throws(() => store.getStateJson('slot'), { code: ErrorCode.Deserialization });
  }
});

test('a number past 2^53 reads back as it was written, and can be written again', () => {
  const value = { id: 2 ** 60 };
  store.setState('slot', Buffer.from(JSON.stringify(value)));
  assert.deepEqual(store.getStateJson('slot'), value);
  store.setStateJson('slot', store.getStateJson('slot'));
  assert.deepEqual(store.getStateJson('slot'), value);
});

test('an own __proto__ key reads back from an item', () => {
  store.registerState({ id: 'proto', strategy: 'append_log' });
  store.appendToState('proto', Buffer.from('{"__proto__":7,"general":2}'));
  for (const read of [store.getStateItemJson('proto', 0), store.getStateItemsJson('proto', [0])[0], store.getStateJson('proto')[0]]) {
    assert.deepEqual(Object.entries(read), [['__proto__', 7], ['general', 2]]);
  }
});
