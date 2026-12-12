// The feed of what has fired: newest first, followed by asking the engine
// every two seconds for alerts detected since the newest one shown.

import {h, byId, clockTime, formatAgo, formatSpan, localStamp, parseTime, valueChips} from './dom.js';
import {api} from './api.js';

const POLL_MS = 2000;
// The feed keeps every alert it has seen for the counts, and shows the latest.
const MAX_ROWS = 200;

// createFeed wires the feed into the page. onStats receives, per rule, how
// often it fired and its latest alert, whenever that changes.
export function createFeed({getUser, onStats}) {
  const list = byId('feed-list');
  const count = byId('feed-count');
  const live = byId('feed-live');
  const liveText = byId('feed-live-text');
  const ruleFilter = byId('filter-rule');
  const symbolFilter = byId('filter-symbol');
  let alerts = [];
  let seen = new Set();
  let cursor = '';
  let loaded = false;
  let loadError = '';
  let rules = [];
  let generation = 0;
  let timer = null;

  function ruleLabel(ruleId) {
    const rule = rules.find((candidate) => candidate.rule_id === ruleId);
    if (!rule) return `deleted rule ${ruleId}`;
    return rule.name || 'Untitled rule';
  }

  function matches(alert) {
    return (ruleFilter.value === '' || alert.rule_id === ruleFilter.value) &&
      (symbolFilter.value === '' || alert.symbol === symbolFilter.value);
  }

  function row(alert, isNew) {
    const delay = alert.detectedMs - alert.triggeredMs;
    return h('article', {class: isNew ? 'alert is-new' : 'alert', dataset: {alert: alert.alert_id}},
      h('div', {class: 'alert-main'},
        h('span', {class: 'symbol'}, alert.symbol),
        h('span', {class: 'alert-rule', dataset: {ruleLabel: alert.rule_id}, title: `Rule ${alert.rule_id}`}, ruleLabel(alert.rule_id)),
        h('time', {
          class: 'alert-time', dateTime: alert.triggered_at,
          title: `Triggered: the time of the tick\n${localStamp(alert.triggeredMs)}\n${alert.triggered_at} UTC\n\n` +
            `Detected: when the engine stored the alert\n${localStamp(alert.detectedMs)}\n${alert.detected_at} UTC`,
        }, clockTime(alert.triggeredMs))),
      h('div', {class: 'alert-sub'},
        h('span', {class: 'values'}, valueChips(alert.values)),
        h('span', {class: 'alert-meta'},
          h('span', {dataset: {ago: String(alert.detectedMs), agoPrefix: 'detected '}}, `detected ${formatAgo(alert.detectedMs)}`),
          h('span', {
            class: 'delay',
            title: 'detected_at minus triggered_at. For an EVAL: symbol the tick carries its own time, so this can be large or negative.',
          }, `delay ${delay < 0 ? '−' : ''}${formatSpan(delay)}`))));
  }

  function renderCount(shown) {
    count.textContent = !loaded ? '' : (shown === alerts.length ? String(alerts.length) : `${shown} of ${alerts.length}`);
  }

  function renderAll() {
    if (!loaded) {
      list.replaceChildren(loadError
        ? h('div', {class: 'empty'}, h('p', {class: 'form-error', role: 'alert'}, `The alerts could not be loaded: ${loadError}`), h('p', null, 'Trying again every two seconds.'))
        : h('p', {class: 'load-state'}, 'Loading alerts'));
      renderCount(0);
      return;
    }
    const shown = alerts.filter(matches);
    renderCount(shown.length);
    if (alerts.length === 0) {
      list.replaceChildren(h('div', {class: 'empty'},
        h('p', {class: 'empty-title'}, 'Nothing has fired yet'),
        h('p', null, 'When a rule’s condition becomes true, its alert appears here within two seconds: the symbol, the rule, the values at that moment and how long the engine took to notice.')));
      return;
    }
    if (shown.length === 0) {
      list.replaceChildren(h('div', {class: 'empty'},
        h('p', {class: 'empty-title'}, 'No alert matches this filter'),
        h('button', {
          type: 'button', class: 'small',
          onclick: () => {
            ruleFilter.value = '';
            symbolFilter.value = '';
            renderAll();
          },
        }, 'Show all alerts')));
      return;
    }
    const rows = shown.slice(0, MAX_ROWS).map((alert) => row(alert, false));
    if (shown.length > MAX_ROWS) rows.push(h('p', {class: 'feed-more'}, `Showing the latest ${MAX_ROWS} of ${shown.length}.`));
    list.replaceChildren(...rows);
  }

  // prepend adds freshly arrived alerts on top without touching the rows
  // that are already there.
  function prepend(added) {
    const shown = alerts.filter(matches);
    renderCount(shown.length);
    const fresh = added.filter(matches);
    if (fresh.length === 0) return;
    if (!list.querySelector('.alert')) {
      renderAll();
      for (const alert of fresh) {
        const node = list.querySelector(`[data-alert="${alert.alert_id}"]`);
        if (node) node.classList.add('is-new');
      }
      return;
    }
    list.prepend(...fresh.map((alert) => row(alert, true)));
    const rows = list.querySelectorAll('.alert');
    for (let i = MAX_ROWS; i < rows.length; i++) rows[i].remove();
  }

  function fillFilter(select, options, allLabel) {
    const chosen = select.value;
    select.replaceChildren(h('option', {value: ''}, allLabel), ...options.map(([value, label]) => h('option', {value}, label)));
    select.value = options.some(([value]) => value === chosen) ? chosen : '';
    return select.value !== chosen;
  }

  function renderFilters() {
    const ruleIds = [...new Set([...rules.map((rule) => rule.rule_id), ...alerts.map((alert) => alert.rule_id)])];
    const symbols = [...new Set(alerts.map((alert) => alert.symbol))].sort();
    const ruleChanged = fillFilter(ruleFilter, ruleIds.map((ruleId) => [ruleId, ruleLabel(ruleId)]), 'All rules');
    const symbolChanged = fillFilter(symbolFilter, symbols.map((symbol) => [symbol, symbol]), 'All symbols');
    if (ruleChanged || symbolChanged) renderAll();
  }

  function publishStats() {
    const stats = new Map();
    // Oldest first, so the last alert written for a rule is its latest.
    for (let i = alerts.length - 1; i >= 0; i--) {
      const alert = alerts[i];
      const stat = stats.get(alert.rule_id) || {count: 0};
      stats.set(alert.rule_id, {count: stat.count + 1, last: alert, lastDetected: alert.detectedMs});
    }
    onStats(stats);
  }

  function setLive(ok, detail) {
    live.querySelector('.dot').dataset.state = ok ? 'ok' : 'down';
    liveText.textContent = ok ? 'Live' : 'Reconnecting';
    live.title = ok ? 'The feed asks the engine for new alerts every two seconds' : detail;
  }

  async function poll() {
    const current = generation;
    try {
      const batch = await api.alerts(getUser(), cursor);
      if (current !== generation) return;
      const added = [];
      for (const alert of batch) {
        if (seen.has(alert.alert_id)) continue;
        seen.add(alert.alert_id);
        added.push({...alert, triggeredMs: parseTime(alert.triggered_at), detectedMs: parseTime(alert.detected_at)});
      }
      added.reverse();
      alerts = [...added, ...alerts];
      // The bound is inclusive and cut to the millisecond, so an alert stored
      // in the same instant as the newest one shown is not missed; the ids
      // already seen are dropped above.
      if (alerts.length > 0) cursor = new Date(Math.floor(alerts[0].detectedMs)).toISOString();
      setLive(true);
      const first = !loaded;
      loaded = true;
      loadError = '';
      if (first) renderAll();
      else if (added.length > 0) prepend(added);
      if (first || added.length > 0) {
        renderFilters();
        publishStats();
      }
    } catch (err) {
      if (current !== generation) return;
      loadError = err.message;
      setLive(false, err.message);
      if (!loaded) renderAll();
    } finally {
      if (current === generation) timer = setTimeout(poll, POLL_MS);
    }
  }

  function start() {
    renderAll();
    renderFilters();
    poll();
  }

  ruleFilter.addEventListener('change', renderAll);
  symbolFilter.addEventListener('change', renderAll);
  start();

  return {
    // publishStats hands the counts out again, for a listener that did not
    // exist yet when the alerts were loaded.
    publishStats,
    // setRules gives the feed the rules' names for its rows and its filter.
    setRules(next) {
      rules = next;
      for (const node of list.querySelectorAll('[data-rule-label]')) {
        const label = ruleLabel(node.dataset.ruleLabel);
        if (node.textContent !== label) node.textContent = label;
      }
      renderFilters();
    },
    // reset starts over for another user.
    reset() {
      generation++;
      clearTimeout(timer);
      alerts = [];
      seen = new Set();
      cursor = '';
      loaded = false;
      loadError = '';
      rules = [];
      ruleFilter.value = '';
      symbolFilter.value = '';
      onStats(new Map());
      start();
    },
  };
}
