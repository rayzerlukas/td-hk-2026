// The page: who is using it, whether the engine is alive, and the three
// parts a trader works with (builder, active rules, what has fired).

import {h, byId, formatAgo, localStamp, parseTime, refreshAges} from './dom.js';
import {api} from './api.js';
import {createBuilder} from './builder.js';
import {createFeed} from './feed.js';
import {createRules} from './rules.js';

const USER_KEY = 'alert-engine.user';
const STATUS_MS = 3000;

// ---- identity: a user is an id in the URL path, nothing more ----

function generateUser() {
  const bytes = crypto.getRandomValues(new Uint8Array(2));
  return `trader-${[...bytes].map((byte) => byte.toString(16).padStart(2, '0')).join('')}`;
}

function rememberUser(id) {
  try {
    localStorage.setItem(USER_KEY, id);
  } catch {
    // Without storage the id lives as long as the page; nothing else changes.
  }
}

function initialUser() {
  let stored = null;
  try {
    stored = localStorage.getItem(USER_KEY);
  } catch {
    stored = null;
  }
  if (stored) return stored;
  const id = generateUser();
  rememberUser(id);
  return id;
}

let user = initialUser();
const getUser = () => user;
const parts = {builder: null, rules: null, feed: null};

const userButton = byId('user-button');
const userForm = byId('user-form');
const userInput = byId('user-input');

function showUser() {
  userButton.textContent = user;
  userButton.hidden = false;
  userForm.hidden = true;
}

function switchUser(id) {
  const next = id.trim();
  if (next !== '' && next !== user) {
    if (parts.builder) parts.builder.leaveUser();
    user = next;
    rememberUser(user);
    if (parts.rules) parts.rules.reset();
    parts.feed.reset();
  }
  showUser();
}

userButton.addEventListener('click', () => {
  userButton.hidden = true;
  userForm.hidden = false;
  userInput.value = user;
  userInput.focus();
  userInput.select();
});
userForm.addEventListener('submit', (event) => {
  event.preventDefault();
  switchUser(userInput.value);
  userButton.focus();
});
userForm.addEventListener('keydown', (event) => {
  if (event.key === 'Escape') {
    showUser();
    userButton.focus();
  }
});
userForm.addEventListener('focusout', (event) => {
  if (!userForm.contains(event.relatedTarget)) showUser();
});
byId('user-new').addEventListener('click', () => {
  switchUser(generateUser());
  userButton.focus();
});

// ---- engine state ----

const streamPill = byId('engine-stream');
const creditsPill = byId('engine-credits');
let lastStatus = null;
let statusError = '';

function setPill(pill, state, text, title) {
  const dot = pill.querySelector('.dot');
  if (dot) dot.dataset.state = state;
  const label = pill.querySelector('.pill-text');
  if (label.textContent !== text) label.textContent = text;
  pill.title = title;
  pill.dataset.state = state;
}

function renderStatus() {
  if (!lastStatus) {
    if (statusError) {
      setPill(streamPill, 'down', 'Engine unreachable', statusError);
      setPill(creditsPill, 'down', 'Credits unknown', statusError);
    }
    return;
  }
  const {stream, credits} = lastStatus;
  if (statusError) {
    setPill(streamPill, 'down', 'Engine unreachable', statusError);
  } else if (!stream.enabled) {
    setPill(streamPill, 'off', 'Live stream off',
      `${stream.disabled_reason}. Rules on EVAL: symbols still get their ticks from POST /eval/ticks.`);
  } else if (!stream.connected) {
    setPill(streamPill, 'warn', 'Stream connecting', stream.last_error || 'Waiting for the connection to Twelve Data.');
  } else {
    const tick = stream.last_event ? `last tick ${formatAgo(parseTime(stream.last_event))}` : 'no tick yet';
    const refused = stream.refused.length > 0 ? ` · ${stream.refused.length} refused` : '';
    const symbols = `${stream.subscribed.length} ${stream.subscribed.length === 1 ? 'symbol' : 'symbols'}`;
    const warming = lastStatus.series ? lastStatus.series.warming : 0;
    const loading = warming > 0 ? ` · ${warming} indicator series loading history` : '';
    const details = [
      `Connected since ${localStamp(parseTime(stream.connected_since))}`,
      stream.last_event ? `Last tick arrived ${localStamp(parseTime(stream.last_event))}` : 'No tick has arrived yet',
      `Reconnects: ${stream.reconnects}`,
      stream.refused.length > 0 ? `Refused by Twelve Data: ${stream.refused.join(', ')}` : '',
      warming > 0 ? 'A rule on an indicator is not checked until the candle history of its series is loaded, which takes up to 70 s on 1min candles' : '',
    ];
    setPill(streamPill, stream.refused.length > 0 ? 'warn' : 'ok', `Stream live · ${symbols} · ${tick}${refused}${loading}`,
      details.filter((line) => line !== '').join('\n'));
  }
  if (!credits) {
    setPill(creditsPill, 'off', 'No API key', 'The engine has no Twelve Data key: backtests are off.');
    return;
  }
  const waiting = Object.values(credits.waiting).reduce((sum, n) => sum + n, 0);
  const paused = credits.paused_until ? parseTime(credits.paused_until) : 0;
  const text = paused > Date.now()
    ? 'Credits paused by Twelve Data'
    : `Credits ${credits.used_this_minute}/${credits.per_minute} this minute${waiting > 0 ? ` · ${waiting} waiting` : ''}`;
  setPill(creditsPill, paused > Date.now() ? 'warn' : 'idle', text, [
    'Twelve Data REST credits spent in the current minute, out of the engine’s budget.',
    paused > Date.now() ? `Twelve Data answered 429; the engine waits until ${localStamp(paused)}.` : '',
    `Requests sent: ${credits.requests} · answered from cache: ${credits.cache_hits} · rate limited: ${credits.rate_limited}`,
  ].filter((line) => line !== '').join('\n'));
}

async function pollStatus() {
  try {
    lastStatus = await api.status();
    statusError = '';
  } catch (err) {
    statusError = err.message;
  }
  renderStatus();
  setTimeout(pollStatus, STATUS_MS);
}

// ---- start ----

async function startBuilder() {
  const loading = byId('builder-loading');
  loading.replaceChildren('Loading the rule language');
  let meta;
  try {
    meta = await api.meta();
  } catch (err) {
    loading.replaceChildren(
      h('span', {class: 'form-error', role: 'alert'}, `The rule language could not be loaded: ${err.message} `),
      h('button', {type: 'button', class: 'small', onclick: startBuilder}, 'Try again'));
    return;
  }
  parts.rules = createRules({
    meta,
    getUser,
    onDuplicate: (rule) => {
      const copy = {symbols: rule.symbols, condition: rule.condition};
      parts.builder.edit(rule.name ? {name: `${rule.name} (copy)`, ...copy} : copy);
    },
    onChange: (rules) => parts.feed.setRules(rules),
  });
  // The feed usually has its alerts before the rule language is loaded; the
  // list of rules, which exists only now, would otherwise show every rule as
  // never fired until the next alert.
  parts.feed.publishStats();
  parts.builder = createBuilder({
    meta,
    getUser,
    onSaved: (ruleId) => parts.rules.refresh(ruleId),
    onDraft: (ruleId) => parts.rules.hide(ruleId),
  });
}

showUser();
parts.feed = createFeed({
  getUser,
  onStats: (stats) => {
    if (parts.rules) parts.rules.applyStats(stats);
  },
});
pollStatus();
startBuilder();
setInterval(() => {
  refreshAges(document.body);
  renderStatus();
}, 1000);
addEventListener('pagehide', () => {
  if (parts.rules) parts.rules.flush(true);
});
