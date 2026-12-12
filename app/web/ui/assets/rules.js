// The list of active rules: what each one watches, when it last fired, and
// the actions on it (backtest, duplicate, delete with undo).

import {h, byId, formatAgo, localStamp} from './dom.js';
import {api} from './api.js';
import {backtestView} from './backtest.js';
import {describeCondition, ruleKind} from './rule.js';

const BACKTEST_DAYS = 30;
// How long a deleted rule can be brought back. The rule is deleted on the
// engine only when this has passed, so until then it keeps being evaluated.
const UNDO_MS = 5000;
// How long a rule that was just created counts as new; the highlight's
// animation in the style sheet runs for the same time.
const FRESH_MS = 5000;
// Rules can also be created by scripts and agents; the list follows them.
const REFRESH_MS = 15000;

// createRules wires the list into the page. onDuplicate receives a rule to
// load into the builder; onChange receives the rules whenever they change.
export function createRules({meta, getUser, onDuplicate, onChange}) {
  const list = byId('rules-list');
  const count = byId('rules-count');
  let rules = null;
  let loadError = '';
  let hidden = null;
  let fresh = null;
  let stats = new Map();
  let generation = 0;
  const pending = new Map();
  const backtests = new Map();
  const failures = new Map();

  function visible() {
    return (rules || []).filter((rule) => rule.rule_id !== hidden);
  }

  async function refresh(freshId) {
    const current = generation;
    if (freshId) {
      // The highlight is for the moment of arrival only; a card that is
      // built again later must not flash a second time.
      fresh = freshId;
      setTimeout(() => {
        if (fresh === freshId) fresh = null;
      }, FRESH_MS);
    }
    try {
      const loaded = await api.rules(getUser());
      if (current !== generation) return;
      rules = loaded;
      loadError = '';
    } catch (err) {
      if (current !== generation) return;
      loadError = err.message;
    }
    render();
    if (rules) onChange(rules);
  }

  function firedText(rule, kind) {
    const stat = stats.get(rule.rule_id);
    if (!stat) {
      return [kind === 'daily' ? 'Evaluated by backtest; a daily rule raises no live alerts.' : 'Has not fired yet.'];
    }
    return [
      'Last fired ',
      h('span', {
        class: 'strong', dataset: {ago: String(stat.lastDetected)},
        title: `Detected ${localStamp(stat.lastDetected)}\n${stat.last.detected_at} UTC`,
      }, formatAgo(stat.lastDetected)),
      ` on ${stat.last.symbol} · `,
      h('span', {class: 'strong'}, `${stat.count} ${stat.count === 1 ? 'alert' : 'alerts'}`),
    ];
  }

  function backtestPanel(rule) {
    const run = backtests.get(rule.rule_id);
    if (!run) return null;
    const close = h('button', {
      type: 'button', class: 'icon', 'aria-label': 'Close the backtest', title: 'Close',
      onclick: () => {
        backtests.delete(rule.rule_id);
        render();
      },
    }, '×');
    let content;
    if (run.state === 'loading') {
      content = h('p', {class: 'load-state'}, 'Reading daily data from Twelve Data. The engine stays within its credit limit, so this can take a while.');
    } else if (run.state === 'error') {
      content = h('div', null,
        h('p', {class: 'form-error', role: 'alert'}, run.message),
        h('button', {type: 'button', class: 'small', onclick: () => runBacktest(rule)}, 'Run again'));
    } else {
      content = backtestView(run.alerts, rule.symbols);
    }
    return h('div', {class: 'rule-backtest'},
      h('div', {class: 'rule-backtest-head'}, h('h4', null, `Backtest, last ${BACKTEST_DAYS} trading days`), close),
      content);
  }

  function card(rule) {
    const name = rule.name || 'Untitled rule';
    if (pending.has(rule.rule_id)) {
      return h('div', {class: 'rule deleted', dataset: {rule: rule.rule_id}},
        h('span', {class: 'deleted-text'}, `Deleted “${name}”.`),
        h('button', {type: 'button', class: 'small', onclick: () => undo(rule.rule_id)}, 'Undo'),
        h('span', {class: 'undo-bar', style: `animation-duration: ${UNDO_MS}ms`}));
    }
    const kind = ruleKind(rule.condition, meta);
    const daily = kind === 'daily';
    const backtestable = kind === 'daily' || kind === 'price';
    const failure = failures.get(rule.rule_id);
    return h('article', {class: rule.rule_id === fresh ? 'rule is-new' : 'rule', dataset: {rule: rule.rule_id}},
      h('div', {class: 'rule-head'},
        h('span', {
          class: `badge ${daily ? 'daily' : 'stream'}`,
          title: daily ? 'Evaluated on closed daily candles, by backtest'
            : kind === 'news' ? 'Fires once per news item of its symbols' : 'Checked on every tick of its symbols',
        }, daily ? 'Daily' : kind === 'news' ? 'News' : 'Stream'),
        h('h3', {class: 'rule-name', title: `${name}\n${rule.rule_id}`}, name),
        h('div', {class: 'rule-actions'},
          backtestable ? h('button', {
            type: 'button', class: 'small', dataset: {action: 'backtest'},
            title: `When this rule would have fired over the last ${BACKTEST_DAYS} trading days`,
            onclick: () => runBacktest(rule),
          }, 'Backtest') : null,
          h('button', {
            type: 'button', class: 'small', dataset: {action: 'duplicate'}, title: 'Start a new rule from this one',
            onclick: () => onDuplicate(rule),
          }, 'Duplicate'),
          h('button', {
            type: 'button', class: 'small danger', dataset: {action: 'delete'}, title: 'Delete; can be undone for a few seconds',
            onclick: () => remove(rule),
          }, 'Delete'))),
      h('div', {class: 'rule-symbols'}, rule.symbols.map((symbol) => h('span', {class: 'symbol-tag'}, symbol))),
      h('p', {class: 'rule-summary'}, `Fires when ${describeCondition(rule.condition)}`),
      h('p', {class: 'rule-fired'}, firedText(rule, kind)),
      failure ? h('p', {class: 'form-error', role: 'alert'}, failure) : null,
      backtestPanel(rule));
  }

  // signature changes whenever a card would look different, so cards that
  // stay the same are kept as they are: nothing flickers and the countdown
  // of an undo keeps running.
  function signature(rule) {
    const stat = stats.get(rule.rule_id);
    const run = backtests.get(rule.rule_id);
    return JSON.stringify([
      rule, pending.has(rule.rule_id), rule.rule_id === fresh, failures.get(rule.rule_id) || '',
      stat ? [stat.count, stat.last.alert_id] : null,
      run ? [run.state, run.message || '', run.alerts ? run.alerts.length : 0] : null,
    ]);
  }

  function render() {
    const shown = visible();
    count.textContent = rules ? String(shown.filter((rule) => !pending.has(rule.rule_id)).length) : '';
    if (!rules || shown.length === 0) {
      let state;
      if (!rules && loadError) {
        state = h('div', {class: 'empty'},
          h('p', {class: 'form-error', role: 'alert'}, `The rules could not be loaded: ${loadError}`),
          h('button', {type: 'button', class: 'small', onclick: () => refresh()}, 'Try again'));
      } else if (!rules) {
        state = h('p', {class: 'load-state'}, 'Loading rules');
      } else {
        state = h('div', {class: 'empty'},
          h('p', {class: 'empty-title'}, 'No rules yet'),
          h('p', null, 'Build one above or start from a template. It appears here the moment it is created, with when it last fired and how often.'));
      }
      list.replaceChildren(state);
      return;
    }
    const existing = new Map([...list.querySelectorAll('[data-rule]')].map((node) => [node.dataset.rule, node]));
    const cards = shown.map((rule) => {
      const sig = signature(rule);
      const kept = existing.get(rule.rule_id);
      if (kept && kept.dataset.sig === sig) return kept;
      const built = card(rule);
      built.dataset.sig = sig;
      return built;
    });
    const stale = loadError ? [h('p', {class: 'form-error', role: 'alert'}, `The list could not be refreshed: ${loadError}`)] : [];
    list.replaceChildren(...stale, ...cards);
  }

  async function runBacktest(rule) {
    const current = generation;
    backtests.set(rule.rule_id, {state: 'loading'});
    render();
    let outcome;
    try {
      outcome = {state: 'done', alerts: await api.backtest(getUser(), rule.rule_id, BACKTEST_DAYS)};
    } catch (err) {
      outcome = {state: 'error', message: err.message};
    }
    if (current !== generation || !backtests.has(rule.rule_id)) return;
    backtests.set(rule.rule_id, outcome);
    render();
  }

  function remove(rule) {
    failures.delete(rule.rule_id);
    const timer = setTimeout(() => commit(rule.rule_id), UNDO_MS);
    pending.set(rule.rule_id, {timer, userId: getUser()});
    render();
    const undoButton = list.querySelector(`[data-rule="${rule.rule_id}"] button`);
    if (undoButton) undoButton.focus();
  }

  function undo(ruleId) {
    clearTimeout(pending.get(ruleId).timer);
    pending.delete(ruleId);
    render();
    const again = list.querySelector(`[data-rule="${ruleId}"] [data-action="delete"]`);
    if (again) again.focus();
  }

  async function commit(ruleId) {
    const {userId} = pending.get(ruleId);
    try {
      await api.deleteRule(userId, ruleId);
    } catch (err) {
      // A rule that is already gone is what deleting wants.
      if (err.status !== 404) {
        pending.delete(ruleId);
        failures.set(ruleId, `The rule could not be deleted: ${err.message}`);
        render();
        return;
      }
    }
    pending.delete(ruleId);
    backtests.delete(ruleId);
    if (rules) rules = rules.filter((rule) => rule.rule_id !== ruleId);
    render();
    if (rules) onChange(rules);
  }

  // flush sends the deletions that are still waiting for an undo. keepalive
  // lets the requests outlive a page that is being closed.
  function flush(keepalive) {
    for (const [ruleId, {timer, userId}] of pending) {
      clearTimeout(timer);
      api.deleteRule(userId, ruleId, {keepalive}).catch(() => {});
    }
    pending.clear();
  }

  setInterval(() => refresh(), REFRESH_MS);
  render();
  refresh();

  return {
    refresh,
    // hide leaves one rule out of the list (the builder's backtest draft);
    // null shows everything again.
    hide(ruleId) {
      hidden = ruleId;
      if (rules) render();
    },
    // applyStats takes the feed's count and latest alert per rule.
    applyStats(next) {
      stats = next;
      if (rules) render();
    },
    flush,
    // reset starts over for another user.
    reset() {
      flush(false);
      generation++;
      rules = null;
      loadError = '';
      fresh = null;
      stats = new Map();
      backtests.clear();
      failures.clear();
      render();
      refresh();
    },
  };
}
