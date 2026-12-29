import assert from 'node:assert/strict';
import test from 'node:test';
import { describeCell } from '../reproduction/site/inspection.mjs';

const data = {
  year: { counts: { exact: [[3], [4]], bbox: [[2], [6]] } },
  hour: { bins: [12], counts: { exact: [[1]], bbox: [[2]] }, full_stages: { baseline: [[0.5]] } },
};

test('selecting a pooled road ignores the last hourly slider position', () => {
  const state = { view: 'spatial', axis: 'hour' };
  const item = { bin: 23, lixel: 0, value: 0.15 };
  assert.equal(describeCell(data, state, 'corrected', item).count, 7);
  assert.equal(describeCell(data, state, 'formula', item).count, 8);
});

test('change inspection distinguishes signed difference from absolute intensity', () => {
  const state = { view: 'difference', axis: 'hour' };
  assert.deepEqual(describeCell(data, state, 'paper', { bin: 0, lixel: 0, value: 0.25 }), {
    label: '12:00',
    count: 1,
    intensity: 0.25,
    change: -0.25,
  });
});
