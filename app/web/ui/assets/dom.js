// Small helpers shared by every part of the page: building elements and
// writing numbers and times the way a trader reads them.

// h builds an element. Properties starting with "on" are event listeners,
// "dataset" is merged into the element's data attributes, and null and
// undefined leave a property out. Children that are null or false are
// skipped, so a part can be left out with a condition.
export function h(tag, props, ...children) {
  const el = document.createElement(tag);
  for (const [key, value] of Object.entries(props || {})) {
    if (value === null || value === undefined) continue;
    if (key === 'class') el.className = value;
    else if (key === 'dataset') Object.assign(el.dataset, value);
    else if (key.startsWith('on')) el.addEventListener(key.slice(2), value);
    else if (key in el && key !== 'list') el[key] = value;
    else if (value !== false) el.setAttribute(key, value === true ? '' : value);
  }
  el.append(...children.flat().filter((child) => child !== null && child !== undefined && child !== false));
  return el;
}

export function byId(id) {
  return document.getElementById(id);
}

// formatNumber groups the thousands and keeps ten significant digits, which
// is every digit of a price and more than an indicator value means:
// 1.0852 stays 1.0852, 48000 becomes 48,000, 66.745479426149 becomes
// 66.74547943.
export function formatNumber(value) {
  if (typeof value !== 'number' || !Number.isFinite(value)) return String(value);
  return value.toLocaleString('en-US', {maximumSignificantDigits: 10});
}

// parseTime reads an RFC 3339 time of the API into milliseconds since the
// epoch, keeping the microseconds as a fraction. It returns NaN for anything
// else.
export function parseTime(iso) {
  const match = /^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(?:\.(\d+))?Z$/.exec(iso || '');
  if (!match) return Date.parse(iso);
  const fraction = match[2] ? Number('0.' + match[2]) * 1000 : 0;
  return Date.parse(match[1] + 'Z') + fraction;
}

const pad = (n, width = 2) => String(n).padStart(width, '0');

// clockTime is the local time of day with milliseconds; the date is added
// when it is not today.
export function clockTime(ms) {
  const d = new Date(ms);
  const time = `${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}.${pad(d.getMilliseconds(), 3)}`;
  const now = new Date();
  const sameDay = d.getFullYear() === now.getFullYear() && d.getMonth() === now.getMonth() && d.getDate() === now.getDate();
  if (sameDay) return time;
  return `${d.toLocaleDateString('en-US', {month: 'short', day: 'numeric'})} ${time}`;
}

// localStamp is the full local date and time with the zone's offset.
export function localStamp(ms) {
  const d = new Date(ms);
  const offset = -d.getTimezoneOffset();
  const sign = offset < 0 ? '-' : '+';
  const zone = `UTC${sign}${pad(Math.floor(Math.abs(offset) / 60))}:${pad(Math.abs(offset) % 60)}`;
  return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())} ` +
    `${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}.${pad(d.getMilliseconds(), 3)} ${zone}`;
}

// formatSpan writes a length of time in at most two units: 85 ms, 1.4 s,
// 3 min 4 s, 2 h 5 min, 3 d 2 h.
export function formatSpan(ms) {
  const abs = Math.abs(ms);
  if (abs < 10) return `${Number(abs.toFixed(1))} ms`;
  if (abs < 1000) return `${Math.round(abs)} ms`;
  if (abs < 60_000) return `${Number((abs / 1000).toFixed(1))} s`;
  const units = [['d', 86_400_000], ['h', 3_600_000], ['min', 60_000], ['s', 1000]];
  const first = units.findIndex(([, size]) => abs >= size);
  const whole = Math.floor(abs / units[first][1]);
  const next = units[first + 1];
  const rest = next ? Math.floor((abs - whole * units[first][1]) / next[1]) : 0;
  return rest > 0 ? `${whole} ${units[first][0]} ${rest} ${next[0]}` : `${whole} ${units[first][0]}`;
}

// formatAgo says how long ago a moment was, coarsely: it is read at a glance.
export function formatAgo(ms, now = Date.now()) {
  const elapsed = now - ms;
  if (elapsed < 1500) return 'just now';
  if (elapsed < 60_000) return `${Math.floor(elapsed / 1000)}s ago`;
  if (elapsed < 3_600_000) return `${Math.floor(elapsed / 60_000)}m ago`;
  if (elapsed < 86_400_000) return `${Math.floor(elapsed / 3_600_000)}h ago`;
  return `${Math.floor(elapsed / 86_400_000)}d ago`;
}

// refreshAges rewrites every "… ago" text under root from the time stored
// next to it, so ages keep moving without anything being rendered again.
export function refreshAges(root) {
  const now = Date.now();
  for (const el of root.querySelectorAll('[data-ago]')) {
    const text = (el.dataset.agoPrefix || '') + formatAgo(Number(el.dataset.ago), now);
    if (el.textContent !== text) el.textContent = text;
  }
}

// valueChips shows an alert's values, label and number, in the engine's
// own order.
export function valueChips(values) {
  const entries = Object.entries(values || {});
  if (entries.length === 0) return h('span', {class: 'muted'}, 'no values');
  return entries.map(([label, value]) =>
    h('span', {class: 'value'}, h('span', {class: 'value-label'}, label), h('span', {class: 'value-number'}, formatNumber(value))));
}
