// Calls to the Go server, relative to the page (same origin; `npm run dev` proxies /api).

async function json(r) {
  const body = await r.json().catch(() => ({}));
  if (!r.ok) throw new Error(body.error || `${r.status} ${r.statusText}`);
  return body;
}

export const get = (path) => fetch(path).then(json);

export const post = (path, body) =>
  fetch(path, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body) }).then(json);

export const del = (path) => fetch(path, { method: 'DELETE' }).then((r) => { if (!r.ok) return json(r); });

// stream follows a run: what happened so far, then live updates. Returns a function that stops it.
export function stream(id, { start, log, event, end }) {
  const es = new EventSource(`api/runs/${id}/stream`);
  es.addEventListener('start', (e) => start?.(JSON.parse(e.data)));
  es.addEventListener('log', (e) => log?.(JSON.parse(e.data)));
  es.addEventListener('event', (e) => event?.(JSON.parse(e.data)));
  es.addEventListener('end', (e) => { es.close(); end?.(JSON.parse(e.data)); });
  return () => es.close();
}
