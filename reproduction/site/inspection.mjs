export function assignment(stage) {
  return stage === 'baseline' || stage === 'formula' ? 'bbox' : 'exact';
}

export function describeCell(data, state, stage, { bin, lixel, value }) {
  const method = assignment(stage);
  if (state.view === 'spatial') {
    // Pooled NKDE includes events without a valid hour. Sum every annual bin
    // and ignore the disabled time slider, even after leaving an hourly view.
    const count = data.year.counts[method].reduce((n, row) => n + row[lixel], 0);
    return { count, label: 'July 2012–April 2017', intensity: value };
  }
  const axis = data[state.axis];
  const time = axis.bins[bin];
  const label = state.axis === 'year' ? String(time) : String(time).padStart(2, '0') + ':00';
  const count = axis.counts[method][bin][lixel];
  const cell = { count, label, intensity: value };
  if (state.view === 'difference' && stage !== 'baseline') {
    cell.change = value - axis.full_stages.baseline[bin][lixel];
  }
  return cell;
}
