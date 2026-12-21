import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { JsStore } from '../index.js';

test('Fractions read as JSON are the ones that were written, in a value and in a list', (t) => {
  const path = join(mkdtempSync(join(tmpdir(), 'chronicle-number-digits-')), 'store');
  let store = JsStore.openOrCreate({ path });
  t.after(() => store.close());
  const numbers = [0.09090909090909091, 0.9036984092950537, 9.355635000000001];
  for (let n = 1; n <= 2000; n++) numbers.push(n / 2003);
  store.registerState({ id: 'value', strategy: 'snapshot' });
  store.registerState({ id: 'list', strategy: 'append_log' });
  store.setStateJson('value', numbers);
  for (const number of numbers) store.appendToStateJson('list', number);
  const check = () => {
    assert.deepEqual(store.getStateJson('value'), numbers);
    assert.deepEqual(store.getStateJson('list'), numbers);
    assert.equal(store.getStateItemJson('list', 1), numbers[1]);
  };
  check();
  store.close();
  store = JsStore.open({ path });
  check();
});
