import fs from 'node:fs';
import { computeField } from './site/compute-field.mjs';

export function verifyFields(data, fixtures) {
  return fixtures.map(({ config, values, raw, den }) => {
    const { a, b, axis, bin } = config;
    const got = computeField(data, config, a, b, axis, bin);
    const n = data.lixels.length;
    if (values.length !== n || raw.length !== n || got.values.length !== n || got.den !== den) {
      throw new Error(`Field dimensions or calendar days differ for ${JSON.stringify(config)}`);
    }
    let error = 0;
    for (let i = 0; i < n; i++) {
      const delta = Math.abs(got.values[i] - values[i]);
      if (!Number.isFinite(delta) || delta > 1e-8 || got.raw[i] !== raw[i]) {
        throw new Error(`Field mismatch at lixel ${data.lixels[i].id} for ${JSON.stringify(config)}`);
      }
      error = Math.max(error, delta);
    }
    return {
      ...config,
      max_absolute_error: error,
      lixels_checked: n,
      raw_counts: 'exact',
      calendar_days: den,
    };
  });
}

if (import.meta.main) {
  const read = (file) => JSON.parse(fs.readFileSync(new URL('./results/' + file, import.meta.url)));
  const cases = verifyFields(read('explorer.json'), read('frontend-golden.json'));
  const receipt = {
    status: 'passed',
    method:
      'Actual shipped pure JS estimator compared against independent direct frozen-CSV event sums, PostGIS exact assignments and unrounded SciPy graph distances. JSON distance rounding tolerance 1e-8.',
    cases,
  };
  fs.writeFileSync(
    new URL('./results/frontend-numerical-validation.json', import.meta.url),
    JSON.stringify(receipt, null, 2),
  );
  console.log(JSON.stringify(receipt, null, 2));
}
