import * as THREE from 'three';
import { computeField } from './compute-field.mjs';
import { OrbitControls } from 'three/addons/controls/OrbitControls.js';
// Vite serves the same results and evidence files that package_explorer.py embeds.
import dataUrl from '../results/explorer.json?url';
import chartsUrl from '../results/chart-data.json?url';
import storyUrl from '../investigation.html?url';
import dashboardUrl from '../decision-dashboard.html?url';

const $ = (id) => document.getElementById(id);
const state = {
  frame: 'focus',
  view: 'compare',
  axis: 'year',
  metric: 'injury',
  bandwidth: 75,
  kernel: 'quartic',
  coverage: 'events',
  cutoff: 0,
  scale: 'p99',
  before: 2013,
  after: 2025,
  early: 'early',
  late: 'recent',
  bin: 16,
};
const groups = { early: [2013, 2019], recent: [2021, 2025], later: [2022, 2025], all: [2013, 2025] };
const colors = ['#2c7bb6', '#abd9e9', '#ffffbf', '#fdae61', '#d7191c'].map((c) => new THREE.Color(c));
const pan = { zoom: 1, x: 0, y: 0 };
let data,
  charts,
  current,
  limit = 1,
  deltaMax = 1,
  animation,
  three = [],
  canvases = [],
  extra = [],
  cache = new Map();
function color(v, max = limit) {
  const u = Math.max(0, Math.min(1, v / (max || 1))) * 4,
    i = Math.min(3, Math.floor(u));
  return (
    '#' +
    colors[i]
      .clone()
      .lerp(colors[i + 1], u - i)
      .getHexString()
  );
}
function differenceColor(v, max = deltaMax) {
  return (
    '#' +
    new THREE.Color('#f7f7f7')
      .lerp(new THREE.Color(v < 0 ? '#287eaf' : '#d65a35'), Math.min(1, Math.abs(v) / (max || 1)))
      .getHexString()
  );
}
function cap(values) {
  const a = values.filter((v) => v > 0).sort((a, b) => a - b);
  return a[Math.min(a.length - 1, Math.floor(a.length * (state.scale === 'p99' ? 0.99 : 1)))] || 1;
}
// The kernel depends on the time series and source period, while the
// selected bin and display filters only choose what to draw.
function series(first, last) {
  const { axis, metric, bandwidth, kernel } = state;
  const key = [axis, first, last, metric, bandwidth, kernel].join('|');
  if (!cache.has(key)) {
    const fields =
      axis === 'year'
        ? data.years.map((year) => computeField(data, state, year, year, axis, 0))
        : Array.from({ length: axis === 'hour' ? 24 : 12 }, (_, i) =>
            computeField(data, state, first, last, axis, i),
          );
    if (cache.size >= 10) cache.delete(cache.keys().next().value);
    cache.set(key, fields);
  }
  return cache.get(key);
}

function fields() {
  if (state.axis === 'year') {
    const all = series();
    return {
      left: all[data.years.indexOf(+state.before)],
      right: all[data.years.indexOf(+state.after)],
      all,
    };
  }
  const left = series(...groups[state.early]),
    right = series(...groups[state.late]);
  return { left: left[state.bin], right: right[state.bin], all: [...left, ...right] };
}
function eligible(v, raw) {
  if (state.view === 'change') return v > 0;
  return v > 0 && (state.coverage === 'full' || raw > 0) && v >= (limit * state.cutoff) / 100;
}
function transform(canvas) {
  const w = canvas.width,
    h = canvas.height,
    b = state.frame === 'focus' ? data.focus_bbox : data.bbox,
    scale = Math.min((w - 60) / (b[2] - b[0]), (h - 60) / (b[3] - b[1])) * pan.zoom,
    cx = (b[0] + b[2]) / 2,
    cy = (b[1] + b[3]) / 2;
  return (p) => [w / 2 + (p[0] - cx) * scale + pan.x * w, h / 2 - (p[1] - cy) * scale + pan.y * h];
}
function lineDistance(p, a, b) {
  const dx = b[0] - a[0],
    dy = b[1] - a[1],
    t = Math.max(0, Math.min(1, ((p[0] - a[0]) * dx + (p[1] - a[1]) * dy) / (dx * dx + dy * dy || 1)));
  return Math.hypot(p[0] - a[0] - t * dx, p[1] - a[1] - t * dy);
}
function drawMap(canvas, field, diff = false, title) {
  const ctx = canvas.getContext('2d'),
    w = canvas.width,
    h = canvas.height,
    xy = transform(canvas),
    ratio = w / (canvas.clientWidth || 700);
  ctx.fillStyle = '#fbfcfe';
  ctx.fillRect(0, 0, w, h);
  ctx.lineCap = 'butt';
  ctx.lineJoin = 'round';
  ctx.strokeStyle = '#bbc5d0';
  ctx.lineWidth = 0.65 * ratio;
  data.lixels.forEach((l) =>
    l.paths.forEach((path) => {
      ctx.beginPath();
      path.forEach((p, j) => (j ? ctx.lineTo(...xy(p)) : ctx.moveTo(...xy(p))));
      ctx.stroke();
    }),
  );
  data.lixels.forEach((l, i) => {
    let v = state.view === 'raw' ? field.raw[i] : field.values[i];
    if (diff) v = current.right.values[i] - current.left.values[i];
    if (diff ? v === 0 : !eligible(v, field.raw[i])) return;
    ctx.strokeStyle = diff ? differenceColor(v) : color(v);
    ctx.lineWidth = 3.6 * ratio;
    l.paths.forEach((path) => {
      ctx.beginPath();
      path.forEach((p, j) => (j ? ctx.lineTo(...xy(p)) : ctx.moveTo(...xy(p))));
      ctx.stroke();
    });
  });
  ctx.fillStyle = '#566b7e';
  ctx.font = `${12 * ratio}px Arial`;
  ctx.textAlign = 'right';
  ctx.fillText('N ↑', w - 18 * ratio, 24 * ratio);
  ctx.textAlign = 'left';
  ctx.fillText('Manhattan approach', 18 * ratio, h - 18 * ratio);
  const b = state.frame === 'focus' ? data.focus_bbox : data.bbox,
    scale = Math.min((w - 60) / (b[2] - b[0]), (h - 60) / (b[3] - b[1])) * pan.zoom;
  ctx.strokeStyle = '#566b7e';
  ctx.lineWidth = ratio;
  ctx.beginPath();
  ctx.moveTo(w - 24 * ratio - 200 * scale, h - 35 * ratio);
  ctx.lineTo(w - 24 * ratio, h - 35 * ratio);
  ctx.stroke();
  ctx.textAlign = 'right';
  ctx.fillText('200 m', w - 24 * ratio, h - 18 * ratio);
  if (title) {
    ctx.fillStyle = '#ffffffea';
    ctx.fillRect(10, 10, 280 * ratio, 38 * ratio);
    ctx.fillStyle = '#203f57';
    ctx.textAlign = 'left';
    ctx.font = `bold ${18 * ratio}px Arial`;
    ctx.fillText(title, 20 * ratio, 35 * ratio);
  }
}
function bindMap(canvas, field, side) {
  let start,
    last,
    moved = false;
  canvas.onpointerdown = (e) => {
    canvas.setPointerCapture(e.pointerId);
    start = [e.clientX, e.clientY];
    last = start;
    moved = false;
  };
  canvas.onpointermove = (e) => {
    if (!last) return;
    const r = canvas.getBoundingClientRect();
    pan.x += (e.clientX - last[0]) / r.width;
    pan.y += (e.clientY - last[1]) / r.height;
    last = [e.clientX, e.clientY];
    moved = moved || Math.hypot(e.clientX - start[0], e.clientY - start[1]) > 4;
    redraw();
  };
  canvas.onpointerup = (e) => {
    last = null;
    if (moved) return;
    const r = canvas.getBoundingClientRect(),
      p = [
        ((e.clientX - r.left) * canvas.width) / r.width,
        ((e.clientY - r.top) * canvas.height) / r.height,
      ],
      xy = transform(canvas);
    let nearest = -1,
      distance = Infinity;
    data.lixels.forEach((l, i) =>
      l.paths.forEach((path) =>
        path.slice(1).forEach((b, j) => {
          const d = lineDistance(p, xy(path[j]), xy(b));
          if (d < distance) {
            distance = d;
            nearest = i;
          }
        }),
      ),
    );
    if (nearest < 0 || distance > (15 * canvas.width) / r.width) return;
    const l = data.lixels[nearest],
      delta = current.right.values[nearest] - current.left.values[nearest];
    $('inspect').textContent =
      `${l.name} · lixel ${l.id} · ${side} · ${field.raw[nearest]} snapped ${state.metric === 'injury' ? 'injury crashes' : 'crashes'} in this time bin · intensity ${field.values[nearest].toPrecision(5)} per 100 observed days${state.view === 'change' ? ' · after−before ' + delta.toPrecision(5) : ''}. Segment counts can include buffered events; headline totals use the raw-point rectangle.`;
  };
  canvas.onwheel = (e) => {
    e.preventDefault();
    pan.zoom = Math.max(0.7, Math.min(12, pan.zoom * Math.exp(-e.deltaY * 0.001)));
    redraw();
  };
}
function resize(canvas) {
  const r = canvas.getBoundingClientRect();
  canvas.width = Math.max(1, Math.round(r.width * Math.min(devicePixelRatio, 2)));
  canvas.height = Math.max(1, Math.round(r.height * Math.min(devicePixelRatio, 2)));
}
function redraw() {
  if (!current) return;
  canvases.forEach((c, i) =>
    drawMap(c, i ? current.right : current.left, state.view === 'change' && i === 1),
  );
  extra.forEach((c, i) =>
    drawMap(
      c,
      i ? current.right : current.left,
      state.view === 'change' && i === 1,
      i ? $('right-title').textContent : $('left-title').textContent,
    ),
  );
}
class Cube {
  constructor(root, style, fieldlist) {
    this.root = root;
    this.style = style;
    this.scene = new THREE.Scene();
    this.scene.background = new THREE.Color('white');
    this.renderer = new THREE.WebGLRenderer({ antialias: true, preserveDrawingBuffer: true });
    this.renderer.setPixelRatio(Math.min(devicePixelRatio, 2));
    root.replaceChildren(this.renderer.domElement);
    this.camera = new THREE.PerspectiveCamera(38, 1, 0.1, 200);
    this.controls = new OrbitControls(this.camera, this.renderer.domElement);
    this.controls.addEventListener('change', () => this.renderer.render(this.scene, this.camera));
    this.scene.add(new THREE.AmbientLight('white', 1.4));
    const light = new THREE.DirectionalLight('white', 1.5);
    light.position.set(10, 20, 10);
    this.scene.add(light);
    const material = style === 'walls' ? new THREE.MeshLambertMaterial() : new THREE.MeshBasicMaterial();
    const entries = [],
      displayBox = state.frame === 'focus' ? data.focus_bbox : data.bbox,
      cx = (displayBox[0] + displayBox[2]) / 2,
      cy = (displayBox[1] + displayBox[3]) / 2;
    fieldlist.forEach((f, t) =>
      data.lixels.forEach((l, i) => {
        if (
          !eligible(f.values[i], f.raw[i]) ||
          !l.paths.some((p) =>
            p.some(
              (q) =>
                q[0] >= displayBox[0] &&
                q[0] <= displayBox[2] &&
                q[1] >= displayBox[1] &&
                q[1] <= displayBox[3],
            ),
          )
        )
          return;
        l.paths.forEach((path) =>
          path.slice(1).forEach((b, j) => entries.push({ a: path[j], b, t, v: f.values[i] })),
        );
      }),
    );
    const mesh = new THREE.InstancedMesh(new THREE.BoxGeometry(1, 1, 1), material, entries.length),
      obj = new THREE.Object3D(),
      spacing = style === 'walls' ? 0.36 : 0.95;
    entries.forEach(({ a, b, t, v }, i) => {
      const dx = b[0] - a[0],
        dy = b[1] - a[1];
      obj.position.set((a[0] + b[0] - 2 * cx) / 200, (t + 0.5) * spacing, -(a[1] + b[1] - 2 * cy) / 200);
      obj.rotation.y = Math.atan2(dy, dx);
      obj.scale.set(
        Math.hypot(dx, dy) / 100,
        style === 'walls' ? spacing * 0.94 : 0.035,
        style === 'walls' ? 0.06 : 0.07,
      );
      obj.updateMatrix();
      mesh.setMatrixAt(i, obj.matrix);
      mesh.setColorAt(i, new THREE.Color(color(v)));
    });
    this.scene.add(mesh);
    const box = displayBox,
      x0 = (box[0] - cx) / 100,
      x1 = (box[2] - cx) / 100,
      z0 = -(box[3] - cy) / 100,
      z1 = -(box[1] - cy) / 100,
      frame = [];
    const edge = (a, b) => frame.push(...a, ...b);
    if (style === 'layers')
      fieldlist.forEach((_, t) => {
        const y = (t + 0.5) * spacing;
        const p = new THREE.Mesh(
          new THREE.PlaneGeometry(x1 - x0, z1 - z0),
          new THREE.MeshBasicMaterial({
            color: 'white',
            transparent: true,
            opacity: 0.05,
            depthWrite: false,
            side: THREE.DoubleSide,
          }),
        );
        p.rotation.x = -Math.PI / 2;
        p.position.set((x0 + x1) / 2, y - 0.02, (z0 + z1) / 2);
        this.scene.add(p);
        const corners = [
          [x0, y, z0],
          [x1, y, z0],
          [x1, y, z1],
          [x0, y, z1],
        ];
        corners.forEach((a, j) => edge(a, corners[(j + 1) % 4]));
      });
    fieldlist.forEach((_, i) => {
      const c = document.createElement('canvas');
      c.width = 180;
      c.height = 65;
      const ctx = c.getContext('2d');
      ctx.fillStyle = '#203f57';
      ctx.font = '24px Arial';
      ctx.fillText(data.years[i], 5, 43);
      const sprite = new THREE.Sprite(
        new THREE.SpriteMaterial({
          map: new THREE.CanvasTexture(c),
          transparent: true,
          depthTest: false,
        }),
      );
      sprite.position.set(x0 - 0.5, (i + 0.5) * spacing, z1);
      sprite.scale.set(2.25, 0.81, 1);
      this.scene.add(sprite);
    });
    const g = new THREE.BufferGeometry();
    g.setAttribute('position', new THREE.Float32BufferAttribute(frame, 3));
    this.scene.add(new THREE.LineSegments(g, new THREE.LineBasicMaterial({ color: '#93a9ba' })));
    this.reset();
    this.observer = new ResizeObserver(() => this.resize());
    this.observer.observe(root);
  }
  reset() {
    const b = state.frame === 'focus' ? data.focus_bbox : data.bbox,
      size = Math.max(b[2] - b[0], b[3] - b[1]) / 100,
      height = data.years.length * (this.style === 'walls' ? 0.36 : 0.95);
    this.camera.position.set(size * 1.05, Math.max(size * 1.3, height * 1.5), size * 1.4);
    this.controls.target.set(0, height * 0.42, 0);
    // Leave room for the year labels and the near corner of the top layer.
    // Narrow panes need a longer camera distance to fit the same street grid.
    const { width, height: paneHeight } = this.root.getBoundingClientRect();
    const fit = Math.max(1, paneHeight / (width || 1));
    const distance = this.style === 'walls' ? 1.4 : 1.5;
    this.camera.position.sub(this.controls.target).multiplyScalar(distance * fit).add(this.controls.target);
    this.controls.update();
    this.resize();
  }
  resize() {
    const r = this.root.getBoundingClientRect();
    if (!r.width || !r.height) return;
    this.renderer.setSize(r.width, r.height);
    this.camera.aspect = r.width / r.height;
    this.camera.updateProjectionMatrix();
    this.renderer.render(this.scene, this.camera);
  }
  dispose() {
    this.observer.disconnect();
    this.controls.dispose();
    this.scene.traverse((o) => {
      if (o.isInstancedMesh) o.dispose();
      o.geometry?.dispose();
      o.material?.map?.dispose();
      o.material?.dispose();
    });
    this.renderer.dispose();
  }
}
function drawMain() {
  three.forEach((c) => c.dispose());
  three = [];
  canvases = [];
  if (state.view === 'cube') {
    three = [new Cube($('left'), 'walls', current.all), new Cube($('right'), 'layers', current.all)];
    return;
  }
  for (let i = 0; i < 2; i++) {
    const c = document.createElement('canvas');
    c.setAttribute('aria-label', i ? 'Later network snapshot' : 'Earlier network snapshot');
    $(i ? 'right' : 'left').replaceChildren(c);
    canvases.push(c);
    resize(c);
    bindMap(
      c,
      i ? current.right : current.left,
      i ? $('right-title').textContent : $('left-title').textContent,
    );
  }
  redraw();
}
function gallery() {
  const root = $('year-gallery');
  root.replaceChildren();
  if (root.hidden || state.axis !== 'year') return;
  for (let i = 0; i < data.years.length; i++) {
    const y = data.years[i],
      b = document.createElement('button');
    b.setAttribute('aria-label', 'Show year ' + y);
    b.setAttribute('aria-pressed', +state.after === y);
    const c = document.createElement('canvas');
    c.width = 720;
    c.height = 650;
    const saved = { ...pan };
    Object.assign(pan, { zoom: 1, x: 0, y: 0 });
    drawMap(c, current.all[i]);
    Object.assign(pan, saved);
    const title = document.createElement('strong');
    title.textContent = y + (y === 2020 ? ' · COVID' : y === 2021 ? ' · recovery' : '');
    const label = document.createElement('small'),
      r = data.annual[i];
    label.textContent =
      (state.metric === 'injury' ? r.injury_crashes : r.crashes) +
      ' raw ' +
      (state.metric === 'injury' ? 'injury crashes' : 'crashes') +
      ' · full year';
    b.append(c, title, label);
    b.onclick = () => {
      state.after = y;
      $('after').value = y;
      update();
      $('maps').scrollIntoView({ behavior: 'smooth' });
    };
    root.append(b);
  }
}
function binLabel() {
  return state.axis === 'hour'
    ? String(state.bin).padStart(2, '0') + ':00–' + String(state.bin).padStart(2, '0') + ':59'
    : new Date(Date.UTC(2020, state.bin, 1)).toLocaleString('en', { month: 'long', timeZone: 'UTC' });
}
function update() {
  $('inspect').textContent =
    'Click a road segment to inspect its snapped count and estimated intensity. Drag to pan or scroll to zoom.';
  current = fields();
  const all =
    state.view === 'raw' ? current.all.flatMap((f) => f.raw) : current.all.flatMap((f) => f.values);
  limit = cap(all);
  deltaMax = Math.max(
    ...current.right.values.map((v, i) => Math.abs(v - current.left.values[i])),
    0.000001,
  );
  const yearly = state.axis === 'year';
  for (const id of ['before-label', 'after-label']) $(id).hidden = !yearly || state.view === 'cube';
  for (const id of ['early-label', 'late-label', 'bin-label']) $(id).hidden = yearly;
  $('animate').hidden = !yearly || state.view === 'cube';
  $('gallery-toggle').disabled = !yearly;
  $('enlarge').disabled = state.view === 'cube';
  $('coverage').disabled = state.view === 'change' || state.view === 'raw';
  $('cutoff').disabled = state.view === 'change';
  $('kernel').disabled = state.view === 'raw';
  $('bandwidth').disabled = state.view === 'raw';
  $('view').querySelector('[value=cube]').disabled = !yearly;
  const unit = state.metric === 'injury' ? 'injury crashes' : 'recorded crashes';
  $('left-title').textContent = yearly
    ? state.before
    : binLabel() + ' · ' + groups[state.early].join('–');
  $('right-title').textContent = yearly
    ? state.after
    : binLabel() + ' · ' + groups[state.late].join('–');
  if (yearly) {
    const a = data.annual.find((r) => +r.year === +state.before),
      b = data.annual.find((r) => +r.year === +state.after),
      field = state.metric === 'injury' ? 'injury_crashes' : 'crashes';
    $('left-count').textContent =
      a[field].toLocaleString() + ' raw ' + unit + ' in study window · ' + a.observed_days + ' days';
    $('right-count').textContent =
      b[field].toLocaleString() + ' raw ' + unit + ' in study window · ' + b.observed_days + ' days';
    const change = a[field] ? 100 * (b[field] / a[field] - 1) : 0;
    $('comparison-result').textContent =
      `In the fixed raw-point window: ${a[field].toLocaleString()} → ${b[field].toLocaleString()} ${unit} (${change >= 0 ? '+' : ''}${change.toFixed(1)}%). ${state.metric === 'all' ? 'The series crosses NYC’s 2020 reporting change; this is not a comparable estimate of all-crash safety improvement.' : 'This is a change in recorded injury burden; traffic exposure and policy effects are not estimated.'}`;
  } else {
    $('left-count').textContent = $('right-count').textContent =
      'Pooled complete-year ' +
      unit +
      (state.view === 'raw' ? ' · raw count' : ' · per 100 observed days');
    $('comparison-result').textContent =
      'Compare the same time bin across periods. The charts below provide raw injury counts and calendar-day frequencies, including weekday and seasonal patterns.';
  }
  if (state.view === 'cube') {
    $('left-title').textContent = 'Road-wall space-time cube';
    $('right-title').textContent = 'Stacked yearly snapshots';
    $('left-count').textContent = $('right-count').textContent =
      'Same 2013–2025 data, same palette; drag to orbit / scroll to zoom';
    $('comparison-result').textContent =
      'The two cube styles show the same 13 complete years and calculated field. Use synchronized yearly snapshots to compare individual years without occlusion.';
  }
  if (state.view === 'change') $('right-title').textContent += ' · change from left';
  $('colorbar').style.background =
    state.view === 'change' ? 'linear-gradient(90deg,#287eaf,#f7f7f7,#d65a35)' : '';
  $('legend-low').textContent = state.view === 'change' ? '−' + deltaMax.toPrecision(3) : '0';
  $('legend-high').textContent = (state.view === 'change' ? deltaMax : limit).toPrecision(3);
  $('legend-note').textContent =
    state.view === 'change'
      ? `Left intensity 0–${limit.toPrecision(3)} · right change from blue (decrease) to orange (increase) · full field without a cutoff`
      : `${state.view === 'raw' ? 'Unsmoothed snapped count' : 'Kernel intensity / 100 observed calendar days'} · shared ${state.scale === 'p99' ? '99th-percentile cap (higher values saturate)' : 'linear maximum'} held across all displayed time bins`;
  $('view-note').textContent =
    state.view === 'raw'
      ? 'Raw lixel counts remove smoothing and keep the same snapped-event locations.'
      : `${state.bandwidth} m spatial support · ${state.kernel === 'quartic' ? 'quartic' : 'Epanechnikov'} kernel · ${yearly ? '1-year temporal bandwidth; no cross-year smoothing' : state.axis === 'hour' ? '2-hour cyclic temporal bandwidth' : '1-month temporal bandwidth'} · ${state.view === 'change' ? 'full-field differences' : state.coverage === 'events' ? 'event-bearing cells' : 'full smoothed coverage'} · display cutoff ${state.view === 'change' ? 0 : state.cutoff}%. ${state.frame === 'focus' ? 'Map shows a 700 m closeup; headline counts cover the full fixed study window.' : 'Map shows the full fixed study window.'}`;
  $('view-note').textContent +=
    ' COVID altered travel in 2020 and the recovery period; use the 2022–2025 period option as a sensitivity check, not as proof of full recovery.';
  if (state.metric === 'all')
    $('view-note').textContent += ' Recorded totals are affected by the 2020 reporting change.';
  drawMain();
  gallery();
}
function exportPNG() {
  const c = document.createElement('canvas');
  c.width = 3200;
  c.height = 1700;
  const ctx = c.getContext('2d');
  ctx.fillStyle = 'white';
  ctx.fillRect(0, 0, c.width, c.height);
  ctx.fillStyle = '#1d3c55';
  ctx.font = 'bold 38px Arial';
  ctx.fillText($('left-title').textContent, 35, 55);
  ctx.fillText($('right-title').textContent, 1635, 55);
  ctx.font = '24px Arial';
  ctx.fillStyle = '#536b7f';
  ctx.fillText($('left-count').textContent, 35, 92);
  ctx.fillText($('right-count').textContent, 1635, 92);
  const saved = { ...pan };
  Object.assign(pan, { zoom: 1, x: 0, y: 0 });
  for (let i = 0; i < 2; i++) {
    const m = document.createElement('canvas');
    m.width = 1600;
    m.height = 1480;
    if (three.length) ctx.drawImage(three[i].renderer.domElement, i * 1600, 110, 1600, 1480);
    else {
      drawMap(m, i ? current.right : current.left, state.view === 'change' && i === 1);
      ctx.drawImage(m, i * 1600, 110);
    }
  }
  Object.assign(pan, saved);
  ctx.font = '22px Arial';
  ctx.fillText(
    `Queensboro Manhattan approach · 2013–2025 complete years · ${$('view-note').textContent}`,
    35,
    1630,
    3130,
  );
  ctx.fillText(
    $('legend-note').textContent +
      ` · scale ${$('legend-low').textContent} to ${$('legend-high').textContent}`,
    35,
    1670,
    3130,
  );
  const a = document.createElement('a');
  a.href = c.toDataURL('image/png');
  a.download = `queensboro-${state.axis}-${state.before}-${state.after}-${state.metric}-${state.view}.png`;
  $('export-image').src = a.href;
  $('export-save').href = a.href;
  $('export-save').download = a.download;
  $('export-dialog').showModal();
}
function enlarge() {
  if (three.length) {
    $('inspect').textContent = 'Use scroll to zoom the 3D cubes, or export the large comparison PNG.';
    return;
  }
  const root = $('large-maps');
  root.replaceChildren();
  extra = [];
  for (let i = 0; i < 2; i++) {
    const c = document.createElement('canvas');
    root.append(c);
    extra.push(c);
    bindMap(
      c,
      i ? current.right : current.left,
      i ? $('right-title').textContent : $('left-title').textContent,
    );
  }
  $('large-dialog').showModal();
  extra.forEach(resize);
  redraw();
}
async function start() {
  try {
    data = window.__REVISIT_DATA__ || (await fetch(dataUrl).then((r) => r.json()));
    charts = window.__REVISIT_CHARTS__ || (await fetch(chartsUrl).then((r) => r.json()));
    for (const id of ['before', 'after']) {
      for (const y of data.years) {
        const option = document.createElement('option');
        option.value = y;
        option.textContent = y + (y === 2020 ? ' · COVID / reporting' : y === 2021 ? ' · recovery' : '');
        $(id).append(option);
      }
      $(id).value = state[id];
    }
    for (const id of [
      'frame',
      'view',
      'axis',
      'metric',
      'bandwidth',
      'kernel',
      'coverage',
      'cutoff',
      'scale',
      'before',
      'after',
      'early',
      'late',
      'bin',
    ])
      $(id).onchange = () => {
        if (animation) {
          clearInterval(animation);
          animation = null;
          $('animate').textContent = 'Play yearly sequence';
        }
        state[id] = ['bandwidth', 'cutoff', 'before', 'after', 'bin'].includes(id)
          ? +$(id).value
          : $(id).value;
        if (id === 'frame') Object.assign(pan, { zoom: 1, x: 0, y: 0 });
        if (id === 'axis') {
          state.bin = state.axis === 'month' ? 8 : 16;
          if (state.axis !== 'year' && state.view === 'cube') {
            state.view = 'compare';
            $('view').value = 'compare';
          }
          setBins();
        }
        update();
      };
    function setBins() {
      $('bin').replaceChildren();
      for (let i = 0; i < (state.axis === 'hour' ? 24 : 12); i++) {
        const o = document.createElement('option');
        o.value = i;
        o.textContent =
          state.axis === 'hour'
            ? String(i).padStart(2, '0') + ':00'
            : new Date(Date.UTC(2020, i, 1)).toLocaleString('en', { month: 'long', timeZone: 'UTC' });
        $('bin').append(o);
      }
      $('bin').value = state.bin;
    }
    setBins();
    for (const [id, factor] of [
      ['zoom-in', 1.4],
      ['zoom-out', 1 / 1.4],
      ['dialog-zoom-in', 1.4],
      ['dialog-zoom-out', 1 / 1.4],
    ])
      $(id).onclick = () => {
        if (three.length) {
          three.forEach((c) => {
            c.camera.position
              .sub(c.controls.target)
              .multiplyScalar(1 / factor)
              .add(c.controls.target);
            c.controls.update();
            c.resize();
          });
        } else {
          pan.zoom = Math.max(0.7, Math.min(12, pan.zoom * factor));
          redraw();
        }
      };
    $('reset').onclick = $('dialog-reset').onclick = () => {
      Object.assign(pan, { zoom: 1, x: 0, y: 0 });
      three.forEach((c) => c.reset());
      redraw();
    };
    $('enlarge').onclick = enlarge;
    $('dialog-close').onclick = () => {
      $('large-dialog').close();
      extra = [];
    };
    $('export').onclick = exportPNG;
    $('export-close').onclick = () => $('export-dialog').close();
    $('animate').onclick = () => {
      if (animation) {
        clearInterval(animation);
        animation = null;
        $('animate').textContent = 'Play yearly sequence';
        return;
      }
      let i = 0;
      $('animate').textContent = 'Pause sequence';
      animation = setInterval(() => {
        state.after = data.years[i++ % data.years.length];
        $('after').value = state.after;
        update();
      }, 1100);
    };
    $('gallery-toggle').onclick = () => {
      $('year-gallery').hidden = !$('year-gallery').hidden;
      $('gallery-toggle').textContent = $('year-gallery').hidden
        ? 'Show yearly gallery'
        : 'Hide yearly gallery';
      gallery();
    };
    function activateTab(report) {
      $('report-panel').hidden = !report;
      $('explore-panel').hidden = report;
      for (const id of ['tab-explore', 'tab-report']) {
        $(id).setAttribute('aria-selected', String(report === (id === 'tab-report')));
        $(id).tabIndex = report === (id === 'tab-report') ? 0 : -1;
      }
      if (report && !$('story').srcdoc) {
        const load = async () => {
          const story =
            window.__INVESTIGATION_HTML__ || (await fetch(storyUrl).then((r) => r.text()));
          $('story').onload = () => {
            const doc = $('story').contentDocument;
            if (doc) {
              doc.documentElement.dataset.theme = 'light';
              const embedStyle = doc.createElement('style');
              embedStyle.textContent =
                '[aria-label="report actions"],.portable-page-header,#title h1{display:none!important;}html,body,.dashboard-shell{background:#fff!important;}.report-shell{padding-top:0!important;}';
              doc.head.append(embedStyle);
              const resize = () => {
                $('story').style.height = Math.max(1000, doc.documentElement.scrollHeight) + 'px';
              };
              new ResizeObserver(resize).observe(doc.body);
              resize();
            }
          };
          $('story').srcdoc = story;
        };
        load();
      }
      if (!report)
        requestAnimationFrame(() => {
          canvases.forEach(resize);
          three.forEach((c) => c.resize());
          redraw();
        });
      history.replaceState(null, '', report ? '#report' : '#maps');
      window.scrollTo({ top: 0, behavior: 'instant' });
    }
    $('tab-report').onclick = () => activateTab(true);
    $('tab-explore').onclick = $('story-explore').onclick = () => activateTab(false);
    for (const id of ['tab-explore', 'tab-report'])
      $(id).onkeydown = (e) => {
        if (['ArrowLeft', 'ArrowRight', 'Home', 'End'].includes(e.key)) {
          e.preventDefault();
          const report = e.key === 'End' || (e.key !== 'Home' && id === 'tab-explore');
          activateTab(report);
          $(report ? 'tab-report' : 'tab-explore').focus();
        }
      };
    document
      .querySelectorAll('header nav a[href^="#"]')
      .forEach((a) => a.addEventListener('click', () => activateTab(false)));
    if (location.hash === '#report') activateTab(true);
    $('dashboard-load').onclick = async () => {
      if (!$('dashboard').srcdoc) {
        const html =
          window.__DECISION_HTML__ || (await fetch(dashboardUrl).then((r) => r.text()));
        $('dashboard').srcdoc = html;
      }
      $('dashboard-container').hidden = false;
      $('dashboard-load').hidden = true;
    };
    for (const [id, value, name] of [
      ['download-results', charts, 'queensboro-aggregate-results.json'],
      [
        'download-provenance',
        { source: data.source, quality: data.quality },
        'queensboro-source-quality.json',
      ],
    ]) {
      $(id).href = URL.createObjectURL(
        new Blob([JSON.stringify(value, null, 2)], { type: 'application/json' }),
      );
      $(id).download = name;
    }
    $('quality-note').textContent =
      `Frozen source: ${new Date(data.source.retrieved_at).toLocaleDateString('en-US')} · ${data.quality.downloaded_records.toLocaleString()} buffer records / ${data.quality.inside_records.toLocaleString()} fixed-window records · ${data.years[0]}–${data.years.at(-1)} complete years only. Raw input hashes and seven checks are included in the evidence package.`;
    new ResizeObserver(() => {
      canvases.forEach(resize);
      extra.forEach(resize);
      redraw();
    }).observe($('comparison'));
    update();
    document.documentElement.dataset.explorerReady = 'true';
  } catch (e) {
    console.error(e);
    $('view-note').textContent = 'Could not load computed results: ' + e.message;
  }
}
start();
