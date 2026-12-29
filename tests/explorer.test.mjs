import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import test from 'node:test';

import { computeField, kernel } from '../revisit/site/compute-field.mjs';
import { verifyFields } from '../revisit/validate_frontend.mjs';

const state = { metric: 'injury', kernel: 'epanechnikov', bandwidth: 100 };
const sample = {
  years: [2023, 2024],
  source_count: 2,
  lixels: [{ id: 9, source: 1 }],
  neighbors: [
    [
      [0, 50],
      [1, 0],
    ],
  ],
  // source, year, zero-based month, hour, all crashes, injury crashes
  aggregates: [
    [0, 2024, 1, 23, 4, 2],
    [1, 2024, 1, 0, 3, 1],
    [1, 2024, 1, -1, 5, 3],
    [1, 2023, 1, 0, 9, 9],
  ],
};

test('midnight includes a buffered neighbor but counts only observations on the target', () => {
  const result = computeField(sample, state, 2024, 2024, 'hour', 0);
  assert.deepEqual(result.raw, [1]);
  assert.equal(result.den, 366);
  assert.equal(result.values[0], (2 * 0.5625 * 0.5625 + 0.75 * 0.75) / 2 / 366);
});

test('February includes crashes with unknown hour and uses the leap-year denominator', () => {
  const result = computeField(sample, { ...state, metric: 'all' }, 2024, 2024, 'month', 1);
  assert.deepEqual(result.raw, [8]);
  assert.equal(result.den, 29);
  assert.equal(result.values[0], ((4 * 0.5625 + 8 * 0.75) * 0.75) / 29);
});

test('invalid parameters cannot silently produce a different kernel or incomplete field', () => {
  assert.throws(() => kernel(0, 100, 'typo'), RangeError);
  assert.throws(() => kernel(0, 0, 'quartic'), RangeError);
  assert.throws(
    () => computeField(sample, { ...state, bandwidth: 110 }, 2024, 2024, 'year', 0),
    RangeError,
  );
  assert.throws(() => computeField(sample, state, 2024, 2024, 'hour', 24), RangeError);
  assert.throws(() => computeField(sample, state, 2022, 2024, 'year', 0), RangeError);
  assert.throws(() => computeField(sample, state, 2024, Infinity, 'year', 0), RangeError);
  assert.throws(() => computeField(sample, { ...state, metric: 'typo' }, 2024, 2024, 'year', 0), RangeError);
});

test('the explorer data shipped to browsers match the independent CSV and PostGIS fixtures', () => {
  const read = (file) => JSON.parse(readFileSync(new URL('../revisit/results/' + file, import.meta.url)));
  const data = read('explorer.json');
  const fixtures = read('frontend-golden.json');
  assert.equal(fixtures.length, 6);
  assert.equal(data.lixels.length, 1095);
  assert.equal(data.focus_bbox.length, 4);
  assert.ok(data.focus_bbox.every(Number.isFinite));
  assert.equal(data.source_lixel_ids.length, data.source_count);
  verifyFields(data, fixtures);
});
