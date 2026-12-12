// The rule builder: a sentence-style editor for a rule, the JSON it sends,
// and the two ways to send it (create, or create and backtest first).

import {h, byId} from './dom.js';
import {api} from './api.js';
import {backtestView} from './backtest.js';
import {
  MAX_DEPTH, NotBuildable, TEMPLATES, conditionFromJSON, conditionToJSON, errorPath, locate, newComparison, newGroup,
  operandsOf, operatorPhrase, parseNumber, parseParameter, pathCovers, pathsOf, printRule, ruleKind, summarize,
} from './rule.js';

const BACKTEST_DAYS = 30;

const COMMON_SYMBOLS = [
  'BTC/USD', 'ETH/USD', 'SOL/USD', 'XRP/USD', 'EUR/USD', 'GBP/USD', 'USD/JPY', 'AUD/USD', 'USD/CHF', 'USD/CAD',
  'XAU/USD', 'AAPL', 'MSFT', 'NVDA', 'GOOGL', 'AMZN', 'TSLA', 'META', 'SPY', 'QQQ',
];

// Paths that exist in Twelve Data's answers for stocks. Any other path of any
// fundamentals endpoint can be typed.
const COMMON_FIELDS = [
  'statistics.valuations_metrics.trailing_pe',
  'statistics.valuations_metrics.forward_pe',
  'statistics.valuations_metrics.price_to_book_mrq',
  'statistics.valuations_metrics.market_capitalization',
  'statistics.financials.profit_margin',
  'statistics.financials.return_on_equity_ttm',
  'statistics.stock_price_summary.beta',
  'statistics.dividends_and_splits.forward_annual_dividend_yield',
  'earnings.earnings.0.surprise_prc',
  'earnings.earnings.0.eps_actual',
  'income_statement.income_statement.0.sales',
  'income_statement.income_statement.1.sales',
];

const OPERAND_LABELS = {price: 'Price', value: 'Number', indicator: 'Indicator', field: 'Fundamental'};

const KIND_LINES = {
  stream: ['Stream rule', 'Checked on every tick; indicators are computed on closed candles. Daily candles and fundamentals are switched off in this rule: a rule is either stream or daily, the engine rejects a mix.'],
  daily: ['Daily rule', 'Evaluated on closed daily candles; backtest shows when it would have fired, it raises no live alerts. Stream intervals are switched off in this rule: a rule is either stream or daily, the engine rejects a mix.'],
  price: ['Stream rule', 'Checked on every tick. It can also be backtested on daily closes.'],
  news: ['News rule', 'Fires once for every news item of a symbol that is published after the rule was created. It is edited as JSON and has no backtest.'],
  mixed: ['Mixed', 'This rule combines a stream interval with daily data. The engine rejects it; use one kind per rule.'],
};

// createBuilder wires the builder into the page. onSaved is called with the
// id of a rule that was created and kept; onDraft with the id of a rule that
// exists only for a backtest (or null when that ends), so the list of active
// rules can leave it out.
export function createBuilder({meta, getUser, onSaved, onDraft}) {
  const el = {
    form: byId('rule-form'), fields: byId('rule-fields'), templates: byId('templates'), visual: byId('builder-visual'),
    name: byId('rule-name'), chips: byId('symbols'), symbolInput: byId('symbol-input'), condition: byId('condition'),
    jsonPanel: byId('builder-json'), jsonTitle: byId('json-title'), jsonCopy: byId('json-copy'), jsonToggle: byId('json-toggle'),
    preview: byId('json-preview'), editor: byId('json-editor'), jsonText: byId('json-text'), jsonMark: byId('json-mark'),
    jsonError: byId('json-error'), summary: byId('summary'), kindLine: byId('kind-line'), formError: byId('form-error'),
    save: byId('save'), backtestFirst: byId('backtest-first'), reset: byId('reset'), hint: byId('actions-hint'), draft: byId('draft'),
  };
  const dailyInterval = meta.intervals.daily;
  const operandKinds = Object.keys(OPERAND_LABELS).filter((kind) => meta.operands.includes(kind));

  let name = '';
  let symbols = [];
  let root = newGroup('all');
  let paths = pathsOf(root);
  let jsonMode = false;
  let busy = false;
  let draft = null;
  let focusNext = null;
  // What the trader typed stays when a template is applied.
  const typed = {name: false, symbols: false};

  // ---- model helpers ----

  function builderBody() {
    const body = {};
    if (name.trim() !== '') body.name = name.trim();
    body.symbols = [...symbols];
    body.condition = conditionToJSON(root);
    return body;
  }

  // lockFor says which kind of rule the other operands already make this
  // one: 'stream', 'daily' or null while the rule could still become either.
  function lockFor(operand) {
    for (const other of operandsOf(root)) {
      if (other === operand) continue;
      if (other.kind === 'field') return 'daily';
      if (other.kind === 'indicator') return other.interval === dailyInterval ? 'daily' : 'stream';
    }
    return null;
  }

  function indicatorList(interval) {
    return interval === dailyInterval ? meta.api_indicators : meta.stream_indicators;
  }

  function streamDefinition(indicatorName) {
    return meta.stream_indicators.find((ind) => ind.name === indicatorName);
  }

  function setIndicator(operand, indicatorName) {
    const definition = streamDefinition(indicatorName);
    const kept = {};
    for (const param of definition ? definition.params : []) {
      if (operand.params[param.name] !== undefined) kept[param.name] = operand.params[param.name];
    }
    Object.assign(operand, {name: indicatorName, output: '', params: kept, extra: []});
  }

  function setIntervalOf(operand, interval) {
    const wasDaily = operand.interval === dailyInterval;
    operand.interval = interval;
    if (wasDaily === (interval === dailyInterval)) return;
    const list = indicatorList(interval);
    if (!list.some((ind) => ind.name === operand.name)) setIndicator(operand, list[0].name);
    if (interval !== dailyInterval) operand.extra = [];
  }

  function newOperand(kind, lock) {
    switch (kind) {
      case 'price':
        return {kind};
      case 'value':
        return {kind, text: ''};
      case 'field':
        return {kind, path: ''};
      default: {
        const interval = lock === 'daily' ? dailyInterval : (meta.intervals.stream.includes('5min') ? '5min' : meta.intervals.stream[0]);
        const list = indicatorList(interval);
        const first = list.find((ind) => ind.name === 'rsi') || list[0];
        return {kind, interval, name: first.name, output: '', params: {}, extra: []};
      }
    }
  }

  function parentOf(target, group = root) {
    for (const child of group.children) {
      if (child === target) return group;
      if (child.type === 'group') {
        const found = parentOf(target, child);
        if (found) return found;
      }
    }
    return null;
  }

  // removeNode takes a line or group out; a group that loses its last line
  // goes with it, and the rule always keeps one line.
  function removeNode(node) {
    const parent = parentOf(node);
    parent.children.splice(parent.children.indexOf(node), 1);
    if (parent.children.length > 0) return;
    if (parent === root) root.children.push(newComparison());
    else removeNode(parent);
  }

  // ---- problems: where the engine (or the page) says something is wrong ----

  function clearProblem() {
    for (const marked of el.form.querySelectorAll('.has-error')) marked.classList.remove('has-error');
    for (const slot of el.form.querySelectorAll('.row-error, .form-error')) {
      slot.hidden = true;
      slot.textContent = '';
    }
    el.jsonMark.hidden = true;
  }

  function showAtForm(message) {
    el.formError.textContent = message;
    el.formError.hidden = false;
  }

  // showProblem puts a message next to the part of the rule its JSON path
  // names: a builder control, or the lines of the JSON editor.
  function showProblem(message) {
    clearProblem();
    const path = errorPath(message);
    if (jsonMode) {
      showInJSON(path, message);
      return;
    }
    let target = null;
    if (path !== '') {
      for (const candidate of el.visual.querySelectorAll('[data-path]')) {
        const covers = pathCovers(candidate.dataset.path, path);
        if (covers && (!target || candidate.dataset.path.length >= target.dataset.path.length)) target = candidate;
      }
    }
    if (!target) {
      showAtForm(message);
      return;
    }
    const param = /parameter "([^"]+)"/.exec(message);
    const control = param && [...target.querySelectorAll('[data-param]')].find((input) => input.dataset.param === param[1]);
    (control || target).classList.add('has-error');
    const holder = target.closest('.cmp, .field-row') || target.closest('.group');
    const slot = holder.querySelector(':scope > .row-error, :scope > .field-body > .row-error');
    slot.textContent = message.slice(path.length + 2);
    slot.title = message;
    slot.hidden = false;
    const focusable = control || (target.matches('input, select, textarea') ? target : target.querySelector('input, select'));
    if (focusable) focusable.focus();
    holder.scrollIntoView({block: 'nearest'});
  }

  function showInJSON(path, message) {
    el.jsonError.hidden = false;
    let found = null;
    if (path !== '' && path !== 'body') {
      try {
        JSON.parse(el.jsonText.value);
        found = locate(el.jsonText.value, path);
      } catch {
        found = null;
      }
    }
    if (!found) {
      el.jsonError.textContent = message;
      return;
    }
    const style = getComputedStyle(el.jsonText);
    const lineHeight = parseFloat(style.lineHeight);
    const firstLine = el.jsonText.value.slice(0, found.start).split('\n').length - 1;
    const lastLine = el.jsonText.value.slice(0, found.end).split('\n').length - 1;
    el.jsonError.textContent = `Line ${firstLine + 1}: ${message}`;
    el.jsonText.focus();
    el.jsonText.setSelectionRange(found.start, found.end);
    el.jsonText.scrollTop = Math.max(0, firstLine * lineHeight - el.jsonText.clientHeight / 2);
    el.jsonMark.dataset.line = String(firstLine);
    el.jsonMark.style.height = `${(lastLine - firstLine + 1) * lineHeight}px`;
    el.jsonMark.hidden = false;
    placeMark();
  }

  function placeMark() {
    if (el.jsonMark.hidden) return;
    const style = getComputedStyle(el.jsonText);
    const top = parseFloat(style.paddingTop) + Number(el.jsonMark.dataset.line) * parseFloat(style.lineHeight) - el.jsonText.scrollTop;
    el.jsonMark.style.transform = `translateY(${top}px)`;
  }

  // localProblem finds what the page can tell without asking the engine.
  function localProblem() {
    if (symbols.length === 0) return 'symbols: add at least one symbol, e.g. EUR/USD';
    for (const operand of operandsOf(root)) {
      const path = paths.get(operand);
      if (operand.kind === 'value' && parseNumber(operand.text) === null) return `${path}.value: enter a number, e.g. 1.085`;
      if (operand.kind === 'field' && operand.path.trim() === '') return `${path}.field: enter <endpoint>.<path>, e.g. statistics.valuations_metrics.trailing_pe`;
    }
    return '';
  }

  // ---- rendering ----

  function changed() {
    clearProblem();
    refresh();
  }

  function restructured() {
    clearProblem();
    renderCondition();
  }

  function renderCondition() {
    const active = document.activeElement;
    const key = focusNext || (active && el.condition.contains(active) ? active.dataset.key : null);
    focusNext = null;
    paths = pathsOf(root);
    el.condition.replaceChildren(renderGroup(root, 1, null, 0));
    if (key) {
      const again = [...el.condition.querySelectorAll('[data-key]')].find((candidate) => candidate.dataset.key === key);
      if (again) again.focus();
    }
    refresh();
  }

  function joiner(group, index, depth) {
    if (index > 0) return group.mode === 'all' ? 'and' : 'or';
    return depth === 1 ? 'When' : '';
  }

  function renderGroup(group, depth, parent, index) {
    const path = paths.get(group);
    const box = h('div', {class: depth > 1 ? 'group nested' : 'group', dataset: {path}});
    if (depth > 1 || group.children.length > 1) {
      const modeButton = (mode, label) => h('button', {
        type: 'button',
        class: group.mode === mode ? 'on' : '',
        'aria-pressed': String(group.mode === mode),
        dataset: {key: `${path}#${mode}`},
        onclick: () => {
          group.mode = mode;
          restructured();
        },
      }, label);
      box.append(h('div', {class: 'group-head'},
        depth > 1 ? h('span', {class: 'joiner'}, joiner(parent, index, depth - 1)) : null,
        h('div', {class: 'segmented', role: 'group', 'aria-label': 'How the lines of this group combine'},
          modeButton('all', 'ALL of'), modeButton('any', 'ANY of')),
        h('span', {class: 'muted'}, group.mode === 'all' ? 'every line must be true' : 'one true line is enough'),
        depth > 1 ? h('button', {
          type: 'button', class: 'icon', 'aria-label': 'Remove group', title: 'Remove group',
          onclick: () => {
            removeNode(group);
            restructured();
          },
        }, '×') : null));
    }
    const rows = h('div', {class: 'group-rows'});
    group.children.forEach((child, i) => {
      rows.append(child.type === 'group' ? renderGroup(child, depth + 1, group, i) : renderComparison(child, group, i, depth));
    });
    const foot = h('div', {class: 'group-foot'},
      h('button', {
        type: 'button', class: 'small quiet', dataset: {key: `${path}#add`},
        onclick: () => {
          group.children.push(newComparison());
          restructured();
        },
      }, '+ condition'),
      depth < MAX_DEPTH ? h('button', {
        type: 'button', class: 'small quiet', dataset: {key: `${path}#group`},
        title: 'A nested group with its own ALL of / ANY of',
        onclick: () => {
          group.children.push(newGroup(group.mode === 'all' ? 'any' : 'all'));
          restructured();
        },
      }, '+ group') : null);
    box.append(rows, foot, h('p', {class: 'row-error', hidden: true}));
    return box;
  }

  function renderComparison(cmp, group, index, depth) {
    const path = paths.get(cmp);
    const onlyLine = group === root && root.children.length === 1;
    const operator = h('select', {
      class: 'op', 'aria-label': 'Comparison', dataset: {key: `${path}#op`, path: `${path}.op`},
      onchange: (event) => {
        cmp.op = event.target.value;
        changed();
      },
    }, meta.operators.map((op) => h('option', {value: op.name, selected: op.name === cmp.op}, operatorPhrase(op.name))));
    return h('div', {class: 'cmp', dataset: {path}},
      h('span', {class: 'joiner'}, joiner(group, index, depth)),
      h('div', {class: 'cmp-body'}, operandEditor(cmp, 'left'), operator, operandEditor(cmp, 'right')),
      onlyLine ? null : h('button', {
        type: 'button', class: 'icon', 'aria-label': 'Remove condition', title: 'Remove condition',
        onclick: () => {
          removeNode(cmp);
          restructured();
        },
      }, '×'),
      h('p', {class: 'row-error', hidden: true}));
  }

  function operandEditor(cmp, side) {
    const operand = cmp[side];
    const path = paths.get(operand);
    const lock = lockFor(operand);
    const kind = h('select', {
      class: 'kind', 'aria-label': side === 'left' ? 'Left side' : 'Right side', dataset: {key: `${path}#kind`},
      onchange: (event) => {
        cmp[side] = newOperand(event.target.value, lock);
        restructured();
      },
    }, operandKinds.map((option) => {
      const off = option === 'field' && lock === 'stream';
      return h('option', {value: option, selected: option === operand.kind, disabled: off},
        off ? `${OPERAND_LABELS[option]} (daily rules only)` : OPERAND_LABELS[option]);
    }));
    const box = h('div', {class: `operand is-${operand.kind}`, dataset: {path}}, kind);
    if (operand.kind === 'value') {
      box.append(h('input', {
        type: 'text', inputMode: 'decimal', class: 'num', value: operand.text, placeholder: 'e.g. 1.085', 'aria-label': 'Number',
        dataset: {key: `${path}#value`, path: `${path}.value`},
        oninput: (event) => {
          operand.text = event.target.value;
          changed();
        },
      }));
    } else if (operand.kind === 'field') {
      box.append(h('input', {
        type: 'text', class: 'path', list: 'field-list', value: operand.path, spellcheck: false,
        placeholder: 'endpoint.path, e.g. earnings.earnings.0.surprise_prc', 'aria-label': 'Fundamentals field',
        title: 'A Twelve Data fundamentals endpoint and the path in its answer. A number in the path is an array index; 0 is the latest report.',
        dataset: {key: `${path}#field`, path: `${path}.field`},
        oninput: (event) => {
          operand.path = event.target.value;
          changed();
        },
      }));
    } else if (operand.kind === 'indicator') {
      box.append(...indicatorControls(operand, `${path}.indicator`, lock));
    }
    return box;
  }

  function indicatorControls(operand, base, lock) {
    const daily = operand.interval === dailyInterval;
    const list = indicatorList(operand.interval);
    const info = list.find((ind) => ind.name === operand.name);
    const definition = streamDefinition(operand.name);
    const summaryOf = (ind) => (meta.api_indicators.find((other) => other.name === ind.name) || {summary: ''}).summary;

    const interval = h('select', {
      class: 'interval', 'aria-label': 'Candle interval', dataset: {key: `${base}#interval`, path: `${base}.interval`},
      title: lock ? `This is a ${lock} rule; a rule cannot mix stream intervals with daily data.` : 'Stream intervals are checked live; 1day uses daily candles from Twelve Data.',
      onchange: (event) => {
        setIntervalOf(operand, event.target.value);
        restructured();
      },
    },
    h('optgroup', {label: lock === 'daily' ? 'Stream (not in a daily rule)' : 'Stream'},
      meta.intervals.stream.map((value) => h('option', {value, selected: value === operand.interval, disabled: lock === 'daily'}, value))),
    h('optgroup', {label: lock === 'stream' ? 'Daily (not in a stream rule)' : 'Daily'},
      h('option', {value: dailyInterval, selected: daily, disabled: lock === 'stream'}, dailyInterval)));

    const indicator = h('select', {
      class: 'ind-name', 'aria-label': 'Indicator', dataset: {key: `${base}#name`, path: `${base}.name`},
      onchange: (event) => {
        setIndicator(operand, event.target.value);
        restructured();
      },
    }, list.map((ind) => {
      const summary = summaryOf(ind);
      return h('option', {value: ind.name, selected: ind.name === operand.name}, summary ? `${ind.name.toUpperCase()} · ${summary}` : ind.name.toUpperCase());
    }));

    const controls = [interval, indicator];
    for (const param of definition ? definition.params : []) {
      const range = `${param.integer ? 'Whole number' : 'Number'} from ${param.min} to ${param.max}`;
      controls.push(h('label', {class: 'param'}, h('span', null, param.name.replaceAll('_', ' ')), h('input', {
        type: 'text', inputMode: 'decimal', size: 4, placeholder: String(param.default),
        value: operand.params[param.name] === undefined ? '' : String(operand.params[param.name]),
        title: daily ? `Passed to Twelve Data as written; its default (${param.default}) applies when empty.` : `${range}; ${param.default} when empty.`,
        dataset: {key: `${base}#${param.name}`, param: param.name},
        oninput: (event) => {
          const text = event.target.value.trim();
          if (text === '') delete operand.params[param.name];
          else operand.params[param.name] = parseParameter(text);
          changed();
        },
      })));
    }
    operand.extra.forEach((pair, i) => {
      controls.push(h('span', {class: 'extra'},
        h('input', {
          type: 'text', size: 11, value: pair.name, placeholder: 'parameter', 'aria-label': 'Parameter name', spellcheck: false,
          dataset: {key: `${base}#extra-name-${i}`},
          oninput: (event) => {
            pair.name = event.target.value;
            changed();
          },
        }),
        h('input', {
          type: 'text', size: 6, value: pair.text, placeholder: 'value', 'aria-label': 'Parameter value', spellcheck: false,
          dataset: {key: `${base}#extra-value-${i}`, param: pair.name},
          oninput: (event) => {
            pair.text = event.target.value;
            changed();
          },
        }),
        h('button', {
          type: 'button', class: 'icon', 'aria-label': 'Remove parameter', title: 'Remove parameter',
          onclick: () => {
            operand.extra.splice(i, 1);
            restructured();
          },
        }, '×')));
    });
    if (daily) {
      controls.push(h('button', {
        type: 'button', class: 'small quiet', dataset: {key: `${base}#add-param`},
        title: 'Any parameter of the Twelve Data indicator; it is passed through as written.',
        onclick: () => {
          operand.extra.push({name: '', text: ''});
          focusNext = `${base}#extra-name-${operand.extra.length - 1}`;
          restructured();
        },
      }, '+ parameter'));
    }
    if (info.outputs.length > 1) {
      controls.push(h('label', {class: 'param'}, h('span', null, 'line'), h('select', {
        class: 'output', dataset: {key: `${base}#output`, path: `${base}.output`},
        onchange: (event) => {
          operand.output = event.target.value;
          changed();
        },
      },
      h('option', {value: '', selected: operand.output === ''}, `${info.default_output} (default)`),
      info.outputs.filter((output) => output !== info.default_output)
        .map((output) => h('option', {value: output, selected: output === operand.output}, output)))));
    }
    return controls;
  }

  function renderSymbols() {
    for (const chip of el.chips.querySelectorAll('.chip')) chip.remove();
    for (const symbol of symbols) {
      el.symbolInput.before(h('span', {class: 'chip'}, symbol, h('button', {
        type: 'button', 'aria-label': `Remove ${symbol}`, title: `Remove ${symbol}`,
        onclick: () => {
          symbols = symbols.filter((other) => other !== symbol);
          typed.symbols = true;
          renderSymbols();
          changed();
          el.symbolInput.focus();
        },
      }, '×')));
    }
    el.symbolInput.placeholder = symbols.length === 0 ? 'Type a symbol, Enter adds it' : 'Add another';
  }

  // addSymbol takes what was typed. Twelve Data symbols are upper case; an
  // EVAL: symbol is whatever its ticks call it, so it is kept as typed.
  function addSymbol(text) {
    const trimmed = text.trim().replace(/,+$/, '').trim();
    if (trimmed === '') return;
    const symbol = /^eval:/i.test(trimmed) ? trimmed : trimmed.toUpperCase();
    if (!symbols.includes(symbol)) symbols.push(symbol);
    typed.symbols = true;
    el.symbolInput.value = '';
    renderSymbols();
    changed();
  }

  // currentBody is what would be sent now; in JSON mode it throws when the
  // text is not JSON.
  function currentBody() {
    return jsonMode ? JSON.parse(el.jsonText.value) : builderBody();
  }

  function refresh() {
    let body = null;
    let broken = '';
    try {
      body = currentBody();
    } catch (err) {
      broken = err.message;
    }
    if (!jsonMode) el.preview.textContent = printRule(body);
    const readable = body !== null && typeof body === 'object' && !Array.isArray(body);
    const kind = readable ? ruleKind(body.condition, meta) : null;
    if (readable) {
      const listed = Array.isArray(body.symbols) ? body.symbols.filter((symbol) => typeof symbol === 'string') : [];
      el.summary.textContent = summarize(listed, body.condition);
    } else {
      el.summary.textContent = broken ? `Not valid JSON yet: ${broken}` : 'A rule is a JSON object with symbols and a condition.';
    }
    el.kindLine.replaceChildren();
    if (kind) {
      const [label, text] = KIND_LINES[kind];
      el.kindLine.append(h('span', {class: `badge ${kind === 'daily' ? 'daily' : 'stream'}`}, label), text);
    }
    const backtestable = kind === 'daily' || kind === 'price';
    el.save.disabled = busy;
    el.save.textContent = busy ? 'Creating' : 'Create rule';
    el.backtestFirst.disabled = busy || !backtestable;
    el.backtestFirst.title = backtestable
      ? 'Creates the rule, shows when it would have fired over the last 30 trading days, then lets you keep or discard it.'
      : 'Backtest runs on daily candles; a rule with a stream indicator can only be evaluated on the stream.';
    el.hint.textContent = jsonMode ? 'Ctrl+Enter creates the rule' : 'Enter creates the rule';
  }

  function setMode(json) {
    jsonMode = json;
    el.visual.hidden = json;
    el.preview.hidden = json;
    el.editor.hidden = !json;
    el.jsonPanel.classList.toggle('wide', json);
    el.jsonTitle.textContent = json ? 'Rule as JSON' : 'Request body';
    el.jsonToggle.textContent = json ? 'Back to builder' : 'Edit as JSON';
  }

  function resetModel() {
    name = '';
    symbols = [];
    root = newGroup('all');
    typed.name = false;
    typed.symbols = false;
    el.name.value = '';
    el.symbolInput.value = '';
  }

  function renderAll() {
    renderSymbols();
    renderCondition();
  }

  // adopt puts a rule's JSON into the builder. It throws NotBuildable when
  // the builder cannot show it.
  function adopt(body, {keepTyped}) {
    if (body === null || typeof body !== 'object' || Array.isArray(body)) throw new NotBuildable('a rule is a JSON object');
    const unknown = Object.keys(body).filter((key) => !['name', 'symbols', 'condition'].includes(key));
    if (unknown.length > 0) throw new NotBuildable(`it has keys the builder would drop: ${unknown.join(', ')}`);
    if (body.name !== undefined && body.name !== null && typeof body.name !== 'string') throw new NotBuildable('the name is not a string');
    const listed = body.symbols === undefined ? [] : body.symbols;
    if (!Array.isArray(listed) || listed.some((symbol) => typeof symbol !== 'string')) throw new NotBuildable('symbols is not an array of strings');
    const parsed = conditionFromJSON(body.condition, meta);
    root = parsed;
    if (!keepTyped || !typed.name) {
      name = body.name || '';
      el.name.value = name;
    }
    if (!keepTyped || !typed.symbols) symbols = [...new Set(listed.map((symbol) => symbol.trim()).filter((symbol) => symbol !== ''))];
  }

  // load shows a rule in the builder, or in the JSON editor when the builder
  // cannot express it.
  function load(body, options = {keepTyped: false}) {
    clearProblem();
    try {
      adopt(body, options);
      setMode(false);
      renderAll();
    } catch (err) {
      if (!(err instanceof NotBuildable)) throw err;
      setMode(true);
      el.jsonText.value = printRule(body);
      refresh();
      el.jsonError.textContent = `This rule is edited as JSON: ${err.message}.`;
      el.jsonError.hidden = false;
    }
  }

  function toggleMode() {
    clearProblem();
    if (!jsonMode) {
      el.jsonText.value = printRule(builderBody());
      setMode(true);
      refresh();
      el.jsonText.focus();
      return;
    }
    let body;
    try {
      body = JSON.parse(el.jsonText.value);
    } catch (err) {
      el.jsonError.textContent = `Not valid JSON: ${err.message}`;
      el.jsonError.hidden = false;
      return;
    }
    try {
      adopt(body, {keepTyped: false});
    } catch (err) {
      if (!(err instanceof NotBuildable)) throw err;
      el.jsonError.textContent = `The builder cannot show this rule: ${err.message}. It can still be created from here.`;
      el.jsonError.hidden = false;
      return;
    }
    typed.name = name !== '';
    typed.symbols = symbols.length > 0;
    setMode(false);
    renderAll();
  }

  async function copyJSON() {
    const text = jsonMode ? el.jsonText.value : el.preview.textContent;
    let done = 'Copied';
    try {
      await navigator.clipboard.writeText(text);
    } catch {
      // Without clipboard permission the text is selected instead, ready for Ctrl+C.
      if (jsonMode) el.jsonText.select();
      else getSelection().selectAllChildren(el.preview);
      done = 'Selected';
    }
    el.jsonCopy.textContent = done;
    setTimeout(() => {
      el.jsonCopy.textContent = 'Copy';
    }, 1500);
  }

  // ---- sending ----

  function setBusy(value) {
    busy = value;
    refresh();
  }

  async function submit(backtestFirst) {
    if (busy || draft) return;
    if (!jsonMode) addSymbol(el.symbolInput.value);
    let body;
    try {
      body = currentBody();
    } catch (err) {
      clearProblem();
      el.jsonError.textContent = `Not valid JSON: ${err.message}`;
      el.jsonError.hidden = false;
      return;
    }
    const local = jsonMode ? '' : localProblem();
    if (local) {
      showProblem(local);
      return;
    }
    clearProblem();
    setBusy(true);
    const userId = getUser();
    try {
      const ruleId = await api.createRule(userId, body);
      if (backtestFirst) {
        openDraft(userId, ruleId, body);
      } else {
        resetModel();
        setMode(false);
        renderAll();
        onSaved(ruleId);
      }
    } catch (err) {
      showProblem(err.message);
    } finally {
      setBusy(false);
    }
  }

  // ---- backtest before keeping ----

  function openDraft(userId, ruleId, body) {
    draft = {userId, ruleId, symbols: Array.isArray(body.symbols) ? body.symbols : []};
    el.fields.disabled = true;
    for (const button of el.templates.querySelectorAll('button')) button.disabled = true;
    el.draft.hidden = false;
    onDraft(ruleId);
    runDraft();
  }

  function closeDraft() {
    draft = null;
    el.fields.disabled = false;
    for (const button of el.templates.querySelectorAll('button')) button.disabled = false;
    el.draft.hidden = true;
    el.draft.replaceChildren();
    onDraft(null);
  }

  function draftActions(...extra) {
    return h('div', {class: 'actions'},
      h('button', {
        type: 'button', class: 'primary', id: 'draft-keep',
        onclick: () => {
          const {ruleId} = draft;
          closeDraft();
          resetModel();
          setMode(false);
          renderAll();
          onSaved(ruleId);
        },
      }, 'Keep rule'),
      h('button', {type: 'button', id: 'draft-discard', onclick: discardDraft}, 'Discard and keep editing'),
      ...extra);
  }

  async function runDraft() {
    const current = draft;
    el.draft.replaceChildren(
      h('h3', null, `Backtest, last ${BACKTEST_DAYS} trading days`),
      h('p', {class: 'load-state'}, 'Reading daily data from Twelve Data. The engine stays within its credit limit, so this can take a while.'));
    let view;
    try {
      const alerts = await api.backtest(current.userId, current.ruleId, BACKTEST_DAYS);
      view = [backtestView(alerts, current.symbols), draftActions()];
    } catch (err) {
      view = [
        h('p', {class: 'form-error', role: 'alert'}, err.message),
        draftActions(h('button', {type: 'button', class: 'quiet', onclick: runDraft}, 'Run again')),
      ];
    }
    if (draft !== current) return;
    el.draft.replaceChildren(
      h('h3', null, `Backtest, last ${BACKTEST_DAYS} trading days`),
      ...view,
      h('p', {class: 'hint'}, 'The rule exists already so that it could be backtested. Keep it, or discard it and go on editing.'));
    el.draft.scrollIntoView({block: 'nearest'});
    const keep = byId('draft-keep');
    if (keep) keep.focus();
  }

  async function discardDraft() {
    const current = draft;
    try {
      await api.deleteRule(current.userId, current.ruleId);
    } catch (err) {
      // A rule that is already gone is what discarding wants.
      if (err.status !== 404) {
        el.draft.append(h('p', {class: 'form-error', role: 'alert'}, `The rule could not be discarded: ${err.message}`));
        return;
      }
    }
    if (draft === current) closeDraft();
  }

  // ---- events ----

  el.templates.append(...TEMPLATES.map((template) => h('button', {
    type: 'button', class: 'small', title: summarize(template.rule.symbols, template.rule.condition),
    onclick: () => load(template.rule, {keepTyped: true}),
  }, template.label)));
  byId('symbol-list').append(...COMMON_SYMBOLS.map((symbol) => h('option', {value: symbol})));
  byId('field-list').append(...COMMON_FIELDS.map((path) => h('option', {value: path})));

  el.name.addEventListener('input', () => {
    name = el.name.value;
    typed.name = name !== '';
    changed();
  });
  el.symbolInput.addEventListener('input', (event) => {
    const text = el.symbolInput.value;
    // A comma, or a choice from the list, completes a symbol without Enter.
    // A symbol typed in full does not: the Enter that follows it would then
    // find an empty box and create the rule.
    const picked = event.inputType === 'insertReplacementText' && COMMON_SYMBOLS.includes(text);
    if (text.endsWith(',') || picked) addSymbol(text);
  });
  el.symbolInput.addEventListener('keydown', (event) => {
    if (event.key === 'Enter' && el.symbolInput.value.trim() !== '') {
      event.preventDefault();
      addSymbol(el.symbolInput.value);
    } else if (event.key === 'Backspace' && el.symbolInput.value === '' && symbols.length > 0) {
      symbols = symbols.slice(0, -1);
      typed.symbols = true;
      renderSymbols();
      changed();
    }
  });
  el.symbolInput.addEventListener('blur', () => addSymbol(el.symbolInput.value));
  el.chips.addEventListener('click', (event) => {
    if (event.target === el.chips) el.symbolInput.focus();
  });
  el.jsonText.addEventListener('input', changed);
  el.jsonText.addEventListener('scroll', placeMark);
  el.jsonText.addEventListener('keydown', (event) => {
    if (event.key === 'Enter' && (event.ctrlKey || event.metaKey)) {
      event.preventDefault();
      submit(false);
    }
  });
  el.jsonToggle.addEventListener('click', toggleMode);
  el.jsonCopy.addEventListener('click', copyJSON);
  el.form.addEventListener('submit', (event) => {
    event.preventDefault();
    submit(false);
  });
  el.backtestFirst.addEventListener('click', () => submit(true));
  el.reset.addEventListener('click', () => {
    clearProblem();
    resetModel();
    setMode(false);
    renderAll();
    el.name.focus();
  });

  setMode(false);
  renderAll();
  byId('builder-loading').hidden = true;
  el.form.hidden = false;

  return {
    // edit loads an existing rule's JSON as the start of a new one.
    edit(body) {
      if (draft) return;
      load(body);
      byId('builder').scrollIntoView({block: 'start', behavior: 'smooth'});
      el.name.focus({preventScroll: true});
    },
    // leaveUser ends a pending backtest draft of the user being left: the
    // rule was created only to be backtested.
    leaveUser() {
      if (!draft) return;
      const {userId, ruleId} = draft;
      closeDraft();
      api.deleteRule(userId, ruleId).catch(() => {});
    },
  };
}
