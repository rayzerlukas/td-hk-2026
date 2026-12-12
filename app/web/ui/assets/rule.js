// The rule language as the page sees it: the builder's model, its conversion
// to and from the API's JSON, and the plain-language summary. Nothing here
// touches the document.
//
// The builder's model:
//   group      {type: 'group', mode: 'all' | 'any', children: [group | comparison]}
//   comparison {type: 'cmp', left: operand, op: string, right: operand}
//   operand    {kind: 'price'}
//              {kind: 'value', text: string}
//              {kind: 'field', path: string}
//              {kind: 'indicator', interval, name, output, params: {name: value}, extra: [{name, text}]}
// The root is always a group; a root with one child is sent as that child.

import {formatNumber} from './dom.js';

// MAX_DEPTH is how many levels of groups the visual builder shows. Deeper
// rules are edited as JSON.
export const MAX_DEPTH = 3;

// NotBuildable says why a rule can only be edited as JSON.
export class NotBuildable extends Error {}

const OPERATOR_PHRASES = {
  gt: 'is above',
  gte: 'is at or above',
  lt: 'is below',
  lte: 'is at or below',
  crosses_above: 'crosses above',
  crosses_below: 'crosses below',
};

// operatorPhrase is how an operator reads in a sentence. An operator the
// page has no phrase for reads as its own name.
export function operatorPhrase(op) {
  return OPERATOR_PHRASES[op] || String(op).replaceAll('_', ' ');
}

// TEMPLATES are starting points that fill the builder with one click.
export const TEMPLATES = [
  {
    label: 'Price crosses a level',
    rule: {
      name: 'BTC/USD crosses above 100,000',
      symbols: ['BTC/USD'],
      condition: {left: {price: {}}, op: 'crosses_above', right: {value: 100000}},
    },
  },
  {
    label: 'RSI oversold',
    rule: {
      name: 'EUR/USD oversold on 5 minutes',
      symbols: ['EUR/USD'],
      condition: {left: {indicator: {name: 'rsi', interval: '5min', time_period: 14}}, op: 'lt', right: {value: 30}},
    },
  },
  {
    label: 'Price above 20-day SMA',
    rule: {
      name: 'AAPL crosses above its 20-day SMA',
      symbols: ['AAPL'],
      condition: {left: {price: {}}, op: 'crosses_above', right: {indicator: {name: 'sma', interval: '1day', time_period: 20}}},
    },
  },
  {
    label: 'MACD crosses signal',
    rule: {
      name: 'AAPL MACD crosses above its signal line',
      symbols: ['AAPL'],
      condition: {
        left: {indicator: {name: 'macd', interval: '1day'}},
        op: 'crosses_above',
        right: {indicator: {name: 'macd', interval: '1day', output: 'macd_signal'}},
      },
    },
  },
  {
    label: 'Earnings beat, low RSI',
    rule: {
      name: 'AAPL earnings beat with low RSI',
      symbols: ['AAPL'],
      condition: {all: [
        {left: {field: 'earnings.earnings.0.surprise_prc'}, op: 'gt', right: {value: 0}},
        {left: {indicator: {name: 'rsi', interval: '1day', time_period: 14}}, op: 'lt', right: {value: 40}},
      ]},
    },
  },
  {
    label: 'Fresh news',
    rule: {
      name: 'AAPL publishes news',
      symbols: ['AAPL'],
      condition: {news: {}},
    },
  },
];

export function newComparison() {
  return {type: 'cmp', left: {kind: 'price'}, op: 'crosses_above', right: {kind: 'value', text: ''}};
}

export function newGroup(mode) {
  return {type: 'group', mode, children: [newComparison()]};
}

// parseNumber reads what a trader types for a constant: "48,000" and
// "1.085" are numbers, anything else is null.
export function parseNumber(text) {
  const cleaned = String(text).replace(/[,\s_]/g, '');
  if (cleaned === '') return null;
  const value = Number(cleaned);
  return Number.isFinite(value) ? value : null;
}

// parseParameter reads an indicator parameter typed into the builder:
// a number when it is one, true or false, otherwise the text itself.
export function parseParameter(text) {
  const trimmed = String(text).trim();
  if (/^-?\d+(\.\d+)?$/.test(trimmed)) return Number(trimmed);
  if (trimmed === 'true') return true;
  if (trimmed === 'false') return false;
  return trimmed;
}

function operandToJSON(operand) {
  switch (operand.kind) {
    case 'price':
      return {price: {}};
    case 'value':
      return {value: parseNumber(operand.text)};
    case 'field':
      return {field: operand.path.trim()};
    default: {
      const indicator = {name: operand.name, interval: operand.interval, ...operand.params};
      for (const {name, text} of operand.extra) {
        if (name.trim() !== '' && text.trim() !== '') indicator[name.trim()] = parseParameter(text);
      }
      if (operand.output) indicator.output = operand.output;
      return {indicator};
    }
  }
}

function nodeToJSON(node) {
  if (node.type === 'group') return {[node.mode]: node.children.map(nodeToJSON)};
  return {left: operandToJSON(node.left), op: node.op, right: operandToJSON(node.right)};
}

// conditionToJSON is the condition the engine receives for the builder's root.
export function conditionToJSON(root) {
  return root.children.length === 1 ? nodeToJSON(root.children[0]) : nodeToJSON(root);
}

// pathsOf maps every group, comparison and operand of the model to its JSON
// path in the request body, the same path the engine names in a 400.
export function pathsOf(root) {
  const paths = new Map();
  const visit = (node, path) => {
    paths.set(node, path);
    if (node.type === 'group') {
      node.children.forEach((child, i) => visit(child, `${path}.${node.mode}[${i}]`));
      return;
    }
    paths.set(node.left, `${path}.left`);
    paths.set(node.right, `${path}.right`);
  };
  if (root.children.length === 1) {
    paths.set(root, 'condition');
    visit(root.children[0], 'condition');
  } else {
    visit(root, 'condition');
  }
  return paths;
}

// operandsOf lists every operand of the model.
export function operandsOf(root) {
  const operands = [];
  const visit = (node) => {
    if (node.type === 'group') node.children.forEach(visit);
    else operands.push(node.left, node.right);
  };
  visit(root);
  return operands;
}

function plainObject(value) {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

function operandFromJSON(json, meta) {
  if (!plainObject(json)) throw new NotBuildable('an operand is not an object');
  const keys = Object.keys(json);
  if (keys.length !== 1) throw new NotBuildable('an operand must have exactly one key');
  const [kind] = keys;
  const value = json[kind];
  switch (kind) {
    case 'price':
      if (!plainObject(value) || Object.keys(value).length > 0) throw new NotBuildable('the builder writes price as {}');
      return {kind: 'price'};
    case 'value':
      if (typeof value !== 'number') throw new NotBuildable('a value must be a number');
      return {kind: 'value', text: String(value)};
    case 'field':
      if (typeof value !== 'string') throw new NotBuildable('a field must be a string');
      return {kind: 'field', path: value};
    case 'indicator':
      return indicatorFromJSON(value, meta);
    default:
      throw new NotBuildable(`the builder has no editor for the operand "${kind}"`);
  }
}

function indicatorFromJSON(json, meta) {
  if (!plainObject(json)) throw new NotBuildable('an indicator is not an object');
  const {name, interval, output, ...rest} = json;
  const daily = interval === meta.intervals.daily;
  if (!daily && !meta.intervals.stream.includes(interval)) throw new NotBuildable(`the builder does not offer the interval ${JSON.stringify(interval)}`);
  const known = (daily ? meta.api_indicators : meta.stream_indicators).find((ind) => ind.name === name);
  if (!known) throw new NotBuildable(`the builder does not offer the indicator ${JSON.stringify(name)} on ${interval}`);
  if (output !== undefined && !known.outputs.includes(output)) throw new NotBuildable(`${name} has no output ${JSON.stringify(output)}`);
  const definition = meta.stream_indicators.find((ind) => ind.name === name);
  const defined = definition ? definition.params.map((p) => p.name) : [];
  const operand = {kind: 'indicator', interval, name, output: output || '', params: {}, extra: []};
  for (const [key, value] of Object.entries(rest)) {
    if (!['number', 'string', 'boolean'].includes(typeof value)) throw new NotBuildable(`the parameter ${key} is not a number, string or boolean`);
    if (defined.includes(key)) operand.params[key] = value;
    else operand.extra.push({name: key, text: String(value)});
  }
  return operand;
}

function nodeFromJSON(json, meta, depth) {
  if (!plainObject(json)) throw new NotBuildable('a condition is not an object');
  const keys = Object.keys(json);
  if ('news' in json) throw new NotBuildable('a news rule has nothing to build, its condition is exactly {"news": {}}');
  const mode = ['all', 'any'].find((key) => key in json);
  if (mode) {
    if (keys.length !== 1) throw new NotBuildable(`a group has keys next to "${mode}"`);
    if (!Array.isArray(json[mode]) || json[mode].length === 0) throw new NotBuildable(`"${mode}" must be a non-empty array`);
    if (depth > MAX_DEPTH) throw new NotBuildable(`it nests groups deeper than the ${MAX_DEPTH} levels the builder shows`);
    return {type: 'group', mode, children: json[mode].map((child) => nodeFromJSON(child, meta, depth + 1))};
  }
  if (keys.length !== 3 || !('left' in json) || !('op' in json) || !('right' in json)) {
    throw new NotBuildable('a comparison needs exactly "left", "op" and "right"');
  }
  if (!meta.operators.some((op) => op.name === json.op)) throw new NotBuildable(`the builder does not offer the operator ${JSON.stringify(json.op)}`);
  return {type: 'cmp', left: operandFromJSON(json.left, meta), op: json.op, right: operandFromJSON(json.right, meta)};
}

// conditionFromJSON turns a condition into the builder's root group, or
// throws NotBuildable with the reason it has to stay JSON.
export function conditionFromJSON(json, meta) {
  const node = nodeFromJSON(json, meta, 1);
  const root = node.type === 'group' ? node : {type: 'group', mode: 'all', children: [node]};
  if (ruleKind(conditionToJSON(root), meta) === 'mixed') {
    throw new NotBuildable('it mixes a stream interval with daily data, and the builder keeps a rule to one kind');
  }
  return root;
}

function eachOperand(node, visit) {
  if (!plainObject(node)) return;
  for (const mode of ['all', 'any']) {
    if (Array.isArray(node[mode])) node[mode].forEach((child) => eachOperand(child, visit));
  }
  for (const side of ['left', 'right']) {
    if (plainObject(node[side])) visit(node[side]);
  }
}

// ruleKind derives how the engine evaluates a condition, from its operands:
//   'stream' an indicator on an intraday interval: checked on every tick
//   'daily'  a 1day indicator or a field: evaluated on closed daily candles
//   'price'  price and constants only: a stream rule that can be backtested
//   'mixed'  stream and daily together, which the engine rejects
//   'news'   the news condition: fires on news items, not on prices
export function ruleKind(condition, meta) {
  if (plainObject(condition) && plainObject(condition.news)) return 'news';
  let intraday = false;
  let daily = false;
  eachOperand(condition, (operand) => {
    if ('field' in operand) daily = true;
    if (plainObject(operand.indicator)) {
      if (operand.indicator.interval === meta.intervals.daily) daily = true;
      else intraday = true;
    }
  });
  if (intraday && daily) return 'mixed';
  if (intraday) return 'stream';
  return daily ? 'daily' : 'price';
}

function describeIndicator(indicator) {
  const {name, interval, output, ...params} = indicator;
  let text = String(name ?? '?').toUpperCase();
  if (typeof output === 'string' && output !== '' && output !== name) {
    text += ' ' + output.replace(`${name}_`, '').replaceAll('_', ' ');
  }
  const parts = [String(interval ?? '?')];
  for (const [key, value] of Object.entries(params)) {
    parts.push(key === 'time_period' ? String(value) : `${key.replaceAll('_', ' ')} ${value}`);
  }
  return `${text}(${parts.join(', ')})`;
}

function describeOperand(operand) {
  if (!plainObject(operand)) return '…';
  if ('price' in operand) return 'price';
  if ('value' in operand) return typeof operand.value === 'number' ? formatNumber(operand.value) : '…';
  if ('field' in operand) return typeof operand.field === 'string' && operand.field !== '' ? operand.field : '…';
  if (plainObject(operand.indicator)) return describeIndicator(operand.indicator);
  return Object.keys(operand)[0] || '…';
}

// describeCondition writes a condition as a sentence fragment:
// "price crosses above 48,000 AND RSI(5min, 14) is below 40".
export function describeCondition(node, nested = false) {
  if (!plainObject(node)) return '…';
  if (plainObject(node.news)) return 'news is published';
  for (const [mode, word] of [['all', ' AND '], ['any', ' OR ']]) {
    if (Array.isArray(node[mode])) {
      const text = node[mode].map((child) => describeCondition(child, true)).join(word);
      return nested && node[mode].length > 1 ? `(${text})` : text;
    }
  }
  return `${describeOperand(node.left)} ${operatorPhrase(node.op ?? '…')} ${describeOperand(node.right)}`;
}

// summarize is the whole rule in plain language.
export function summarize(symbols, condition) {
  const text = describeCondition(condition);
  if (symbols.length === 1) return `Fires when ${symbols[0]} ${text}`;
  if (symbols.length > 1) return `For each of ${symbols.join(', ')}: fires when ${text}`;
  return `Fires when ${text}`;
}

// printRule writes a rule as indented JSON with each operand on one line,
// which keeps a comparison readable in a narrow panel. It is what the
// preview shows, what is copied and what the JSON editor starts from.
export function printRule(body) {
  if (!plainObject(body)) return inline(body);
  const entries = Object.entries(body).map(([key, value]) =>
    `  ${JSON.stringify(key)}: ${key === 'condition' ? printNode(value, '  ') : inline(value)}`);
  return `{\n${entries.join(',\n')}\n}`;
}

function printNode(node, indent) {
  if (!plainObject(node)) return inline(node);
  const keys = Object.keys(node);
  const mode = keys.length === 1 && Array.isArray(node[keys[0]]) && ['all', 'any'].includes(keys[0]) ? keys[0] : '';
  if (mode) {
    const children = node[mode].map((child) => `${indent}  ${printNode(child, indent + '  ')}`);
    return `{"${mode}": [\n${children.join(',\n')}\n${indent}]}`;
  }
  if (keys.length === 0) return '{}';
  const lines = keys.map((key) => `${indent}  ${JSON.stringify(key)}: ${inline(node[key])}`);
  return `{\n${lines.join(',\n')}\n${indent}}`;
}

// inline is JSON on one line with a space after every colon and comma.
function inline(value) {
  if (Array.isArray(value)) return `[${value.map(inline).join(', ')}]`;
  if (plainObject(value)) {
    return `{${Object.entries(value).map(([key, item]) => `${JSON.stringify(key)}: ${inline(item)}`).join(', ')}}`;
  }
  return JSON.stringify(value);
}

// errorPath splits an engine message "<path>: <what to fix>" and returns the
// path, or '' when the message does not start with one.
export function errorPath(message) {
  const match = /^([A-Za-z_]\w*(?:\.\w+|\[\d+\])*): /.exec(message);
  return match ? match[1] : '';
}

// pathCovers reports whether the JSON path outer is path itself or one of
// its ancestors.
export function pathCovers(outer, path) {
  return path === outer || path.startsWith(outer + '.') || path.startsWith(outer + '[');
}

// locate finds where the value at a JSON path sits in JSON text, as
// character offsets. When the text ends before the path does, it returns the
// deepest value on the way. text must be valid JSON.
export function locate(text, path) {
  const segments = [];
  for (const match of path.matchAll(/([^.[\]]+)|\[(\d+)\]/g)) {
    segments.push(match[2] === undefined ? match[1] : Number(match[2]));
  }
  let i = 0;
  const skipSpace = () => {
    while (i < text.length && /\s/.test(text[i])) i++;
  };
  const readString = () => {
    const start = i;
    i++;
    while (text[i] !== '"') i += text[i] === '\\' ? 2 : 1;
    i++;
    return JSON.parse(text.slice(start, i));
  };
  const skipValue = () => {
    skipSpace();
    if (text[i] === '"') {
      readString();
    } else if (text[i] === '{' || text[i] === '[') {
      const close = text[i] === '{' ? '}' : ']';
      i++;
      for (skipSpace(); text[i] !== close; skipSpace()) {
        if (close === '}') {
          readString();
          skipSpace();
          i++;
        }
        skipValue();
        skipSpace();
        if (text[i] === ',') i++;
      }
      i++;
    } else {
      while (i < text.length && !/[\s,\]}]/.test(text[i])) i++;
    }
  };
  const find = (depth) => {
    skipSpace();
    const start = i;
    const segment = segments[depth];
    if (text[i] === '{' && typeof segment === 'string') {
      i++;
      for (skipSpace(); text[i] !== '}'; skipSpace()) {
        const key = readString();
        skipSpace();
        i++;
        if (key === segment) return find(depth + 1);
        skipValue();
        skipSpace();
        if (text[i] === ',') i++;
      }
    } else if (text[i] === '[' && typeof segment === 'number') {
      i++;
      for (let index = 0; ; index++) {
        skipSpace();
        if (text[i] === ']') break;
        if (index === segment) return find(depth + 1);
        skipValue();
        skipSpace();
        if (text[i] === ',') i++;
      }
    }
    i = start;
    skipValue();
    return {start, end: i};
  };
  return find(0);
}
