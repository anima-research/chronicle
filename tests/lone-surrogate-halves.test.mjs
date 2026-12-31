import assert from 'node:assert/strict';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { after, test } from 'node:test';
import { JsStore } from '../index.js';

const dir = mkdtempSync(join(tmpdir(), 'chronicle-lone-halves-'));
after(() => rmSync(dir, { recursive: true, force: true }));
const bytes = (value) => Buffer.from(JSON.stringify(value));
const parsed = (buffer) => JSON.parse(buffer.toString('utf8'));

for (const [name, half] of [['high', '\ud800'], ['low', '\udc00']]) {
  test(`A list whose edit escapes a lone ${name} half reads it as U+FFFD, also after a reopen`, () => {
    const path = join(dir, `edit-${name}`);
    let store = JsStore.openOrCreate({ path });
    try {
      store.registerState({ id: 'items', strategy: 'append_log' });
      store.appendToStateJson('items', { text: 'first' });
      store.appendToStateJson('items', { text: 'second' });
      const edit = store.editStateItem('items', 1, bytes({ text: `a${half}b \u{1f600} \\ud800` }));
      const items = [{ text: 'first' }, { text: 'a\ufffdb \u{1f600} \\ud800' }];
      const reads = () => {
        assert.deepEqual(store.getStateJson('items'), items);
        assert.deepEqual(store.getStateJsonAt('items', edit.sequence), items);
        assert.deepEqual(store.getStateItemJson('items', 0), items[0]);
        assert.deepEqual(store.getStateItemsJson('items', [1, 0]), [items[1], items[0]]);
        assert.deepEqual(parsed(store.getState('items')), items);
        assert.deepEqual(parsed(store.getStateSlice('items', 0, 2)), items);
        assert.deepEqual(parsed(store.getStateTail('items', 1)), [items[1]]);
      };
      reads();
      store.close();
      store = JsStore.open({ path });
      reads();
    } finally {
      store.close();
    }
  });

  test(`The JSON getters read raw writes that escape a lone ${name} half`, () => {
    const store = JsStore.openOrCreate({ path: join(dir, `raw-${name}`) });
    try {
      store.registerState({ id: 'value', strategy: 'snapshot' });
      const set = store.setState('value', bytes({ text: half }));
      assert.deepEqual(store.getStateJson('value'), { text: '\ufffd' });
      assert.deepEqual(store.getStateJsonAt('value', set.sequence), { text: '\ufffd' });
      // The bytes of a value that nothing was applied to are still the caller's.
      assert.deepEqual(store.getState('value'), bytes({ text: half }));

      // The last item, which the store reads from its own record.
      store.registerState({ id: 'items', strategy: 'append_log' });
      store.appendToState('items', bytes(half));
      assert.equal(store.getStateItemJson('items', 0), '\ufffd');
      assert.deepEqual(store.getStateItemsJson('items', [0]), ['\ufffd']);
    } finally {
      store.close();
    }
  });
}

// napi-rs reads each key as a Rust string, U+FFFD for the half, and then finds
// no property of that name. The README says so: change it if this changes.
test('The JSON setters drop a key that holds a lone half; a read of a raw write keeps it as U+FFFD', () => {
  const store = JsStore.openOrCreate({ path: join(dir, 'keys') });
  try {
    store.registerState({ id: 'value', strategy: 'snapshot' });
    store.registerState({ id: 'items', strategy: 'append_log' });
    for (const half of ['\ud800', '\udc00']) {
      const value = { [`k${half}`]: 1, plain: { [half]: 2, kept: 3 } };
      const dropped = { plain: { kept: 3 } };
      store.setStateJson('value', value);
      assert.deepEqual(parsed(store.getState('value')), dropped);
      const first = store.getStateLen('items');
      store.appendToStateJson('items', value);
      store.appendManyToStateJson('items', [value]);
      store.appendToState('items', bytes(value));
      const kept = { 'k\ufffd': 1, plain: { '\ufffd': 2, kept: 3 } };
      assert.deepEqual(store.getStateJson('items').slice(first ?? 0), [dropped, dropped, kept]);
    }
  } finally {
    store.close();
  }
});
