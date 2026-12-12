// How a backtest's answer is shown, in the builder and in the list of rules.

import {h, valueChips} from './dom.js';

const WEEKDAYS = ['Sun', 'Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat'];

// backtestView lists the firings per symbol, in the rule's symbol order:
// the candle's date and the values on that day.
export function backtestView(alerts, symbols) {
  const total = alerts.length;
  // An EVAL: symbol has only the ticks posted for it and no daily candles,
  // so "did not fire" would claim a result that was never computed.
  const noHistory = (symbol) => symbol.startsWith('EVAL:');
  const headline = total === 0
    ? (symbols.length > 0 && symbols.every(noHistory) ? 'Nothing to backtest: EVAL: symbols have no daily history.' : 'It would not have fired.')
    : `It would have fired ${total === 1 ? 'once' : `${total} times`}.`;
  const order = [...new Set([...symbols, ...alerts.map((alert) => alert.symbol)])];
  return h('div', {class: 'backtest'},
    h('p', {class: 'backtest-headline'}, headline),
    order.map((symbol) => {
      const fired = alerts.filter((alert) => alert.symbol === symbol);
      return h('div', {class: 'backtest-symbol'},
        h('div', {class: 'backtest-symbol-head'},
          h('span', {class: 'symbol'}, symbol),
          h('span', {class: 'muted'}, fired.length === 0 ? (noHistory(symbol) ? 'no daily history' : 'did not fire') : `${fired.length} ${fired.length === 1 ? 'firing' : 'firings'}`)),
        fired.length === 0 ? null : h('ol', {class: 'backtest-days'}, fired.map((alert) => h('li', null,
          h('time', {class: 'backtest-date', dateTime: alert.triggered_at}, alert.triggered_at),
          h('span', {class: 'muted backtest-weekday'}, weekday(alert.triggered_at)),
          h('span', {class: 'values'}, valueChips(alert.values))))));
    }));
}

// weekday names the day of a candle's date, which has no time zone.
function weekday(date) {
  const day = new Date(`${date}T00:00:00Z`).getUTCDay();
  return Number.isNaN(day) ? '' : WEEKDAYS[day];
}
