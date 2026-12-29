// Keep this implementation independent of the Python estimator. The frozen
// comparison fixtures use CSV records and unrounded network distances.
export function kernel(distance, bandwidth, kind) {
  if (!Number.isFinite(distance) || !Number.isFinite(bandwidth) || bandwidth <= 0) {
    throw new RangeError('Expected a finite distance and a positive finite bandwidth');
  }
  const base = Math.max(0, 1 - (distance / bandwidth) ** 2);
  if (kind === 'quartic') return (15 / 16) * base ** 2;
  if (kind === 'epanechnikov') return 0.75 * base;
  throw new RangeError(`Unknown kernel ${kind}`);
}

function observedDays(first, last, month) {
  let days = 0;
  for (let year = first; year <= last; year++) {
    if (month != null) {
      // Day zero of the next UTC month is the last day of this one.
      days += new Date(Date.UTC(year, month + 1, 0)).getUTCDate();
    } else {
      days += (Date.UTC(year + 1, 0, 1) - Date.UTC(year, 0, 1)) / 86400000;
    }
  }
  return days;
}

export function computeField(data, state, first, last, axis, bin) {
  const cycle = { year: 1, month: 12, hour: 24 }[axis];
  if (!Number.isInteger(cycle) || !Number.isInteger(bin) || bin < 0 || bin >= cycle) {
    throw new RangeError('Invalid axis or time bin');
  }
  if (!Number.isInteger(first) || !Number.isInteger(last) || first < 1000 || last > 9999 || first > last) {
    throw new RangeError('Expected an ordered range of four-digit years');
  }
  if (data.years && (first < data.years[0] || last > data.years.at(-1))) {
    throw new RangeError('Calendar window includes years outside the observations');
  }
  if (state.metric !== 'injury' && state.metric !== 'all') throw new RangeError('Unknown crash metric');
  if (!Number.isFinite(state.bandwidth) || state.bandwidth <= 0 || state.bandwidth > 100) {
    throw new RangeError('Expected a positive bandwidth within the 100 m routing radius');
  }

  const raw = new Float64Array(data.source_count);
  const weighted = new Float64Array(data.source_count);
  const temporalBandwidth = axis === 'hour' ? 2 : 1;
  // Count observations and smooth time in the same pass. An unknown hour
  // still contributes to annual and monthly snapshots.
  for (const [source, year, month, hour, total, injuries] of data.aggregates) {
    if (year < first || year > last) continue;
    const eventBin = axis === 'year' ? 0 : axis === 'month' ? month : hour;
    if (eventBin < 0) continue;
    const count = state.metric === 'injury' ? injuries : total;
    if (eventBin === bin) raw[source] += count;
    const difference = Math.abs(eventBin - bin);
    const distance = Math.min(difference, cycle - difference);
    weighted[source] += (count * kernel(distance, temporalBandwidth, state.kernel)) / temporalBandwidth;
  }

  // Source indices include the surrounding buffer. Only targets inside the
  // viewport are returned, with intensity per 100 observed calendar days.
  const den = observedDays(first, last, axis === 'month' ? bin : null);
  const values = data.neighbors.map((neighbors) => {
    let sum = 0;
    for (const [source, distance] of neighbors) {
      sum += (weighted[source] * kernel(distance, state.bandwidth, state.kernel)) / state.bandwidth;
    }
    return (sum * 100) / den;
  });
  return { values, raw: data.lixels.map((lixel) => raw[lixel.source]), den };
}
