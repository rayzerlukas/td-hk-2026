// The engine's public API, exactly as an agent would call it. The page uses
// nothing else.

// ApiError carries the engine's own message. status is 0 when the engine
// could not be reached at all.
class ApiError extends Error {
  constructor(status, message) {
    super(message);
    this.status = status;
  }
}

async function request(method, url, body, options = {}) {
  let response;
  try {
    response = await fetch(url, {
      method,
      headers: body === undefined ? {} : {'Content-Type': 'application/json'},
      body: body === undefined ? undefined : JSON.stringify(body),
      keepalive: options.keepalive === true,
    });
  } catch {
    throw new ApiError(0, 'The engine did not answer. Check that it is running; the page keeps trying.');
  }
  if (response.status === 204) return null;
  let payload = null;
  try {
    payload = await response.json();
  } catch {
    throw new ApiError(response.status, `The engine answered ${response.status} without JSON.`);
  }
  if (!response.ok) {
    throw new ApiError(response.status, payload && typeof payload.error === 'string' ? payload.error : `The engine answered ${response.status}.`);
  }
  return payload;
}

const user = (id) => `/users/${encodeURIComponent(id)}`;

export const api = {
  meta: () => request('GET', '/meta'),
  status: () => request('GET', '/status'),
  rules: (userId) => request('GET', `${user(userId)}/rules`).then((body) => body.rules),
  createRule: (userId, rule) => request('POST', `${user(userId)}/rules`, rule).then((body) => body.rule_id),
  deleteRule: (userId, ruleId, options) => request('DELETE', `${user(userId)}/rules/${encodeURIComponent(ruleId)}`, undefined, options),
  alerts: (userId, since) =>
    request('GET', `${user(userId)}/alerts${since ? `?since=${encodeURIComponent(since)}` : ''}`).then((body) => body.alerts),
  backtest: (userId, ruleId, days) =>
    request('GET', `${user(userId)}/rules/${encodeURIComponent(ruleId)}/backtest?days=${days}`).then((body) => body.alerts),
};
