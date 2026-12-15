<script>
  // Past runs, newest first, kept in .envyard/runs next to the workspace.
  import RunDetail from './RunDetail.svelte';
  import Icon from '../lib/Icon.svelte';
  import { get, del } from '../lib/api.js';

  let { workspace, selected = $bindable(), version, tab = '', onchange, onrerun } = $props();
  let runs = $state([]);

  function refresh() {
    get('api/runs').then((r) => { runs = r; if (!selected && r.length) selected = r[0].id; });
  }
  $effect(() => { version; refresh(); });
  // while something runs, keep the list fresh
  $effect(() => {
    if (!runs.some(live)) return;
    const t = setInterval(refresh, 3000);
    return () => clearInterval(t);
  });

  async function remove(id) {
    if (!confirm('Delete this run from the history?')) return;
    await del(`api/runs/${id}`);
    runs = runs.filter((r) => r.id !== id);
    if (selected === id) selected = runs[0]?.id;
  }

  const live = (r) => r.status === 'running' || r.status === 'queued';
  const when = (iso) => new Date(iso).toLocaleString(undefined, { month: 'short', day: 'numeric', hour: '2-digit', minute: '2-digit' });
  const took = (r) => r.ended ? `${Math.round((new Date(r.ended) - new Date(r.started)) / 1000)}s` : '…';
  const kinds = { test: 'Test', up: 'Up', down: 'Down', publish: 'Publish' };
</script>

<div class="hist">
  <aside class="list scroll">
    <div class="head">
      <h1>History</h1>
      <p class="sub">{runs.length} run{runs.length === 1 ? '' : 's'}</p>
    </div>
    {#if !runs.length}<p class="muted pad">No runs yet.</p>{/if}
    {#each runs as r (r.id)}
      <!-- svelte-ignore a11y_click_events_have_key_events, a11y_no_static_element_interactions -->
      <div class="item" class:on={selected === r.id} onclick={() => (selected = r.id)}>
        <span class="dot {r.status}"></span>
        <div class="txt">
          <span class="title">{kinds[r.request.kind]}{r.request.flow ? ` · ${r.request.flow}` : r.request.kind === 'test' ? ' · all flows' : ''}</span>
          <span class="faint small">{when(r.started)} · {took(r)}{r.request.kind === 'test' && !live(r) ? ` · ${r.passed}/${r.passed + r.failed} passed` : ''}{r.by ? ` · ${r.by}` : ''}</span>
        </div>
        {#if !live(r)}
          <button class="x" title="Delete" onclick={(e) => { e.stopPropagation(); remove(r.id); }}><Icon name="trash" size={14} /></button>
        {/if}
      </div>
    {/each}
  </aside>
  <section class="main">
    {#if selected}<RunDetail id={selected} {workspace} initialTab={tab} {onrerun} onend={() => { refresh(); onchange?.(); }} />{/if}
  </section>
</div>

<style>
  .hist { display: grid; grid-template-columns: 300px 1fr; height: 100%; }
  .list { border-right: 1px solid var(--line); padding: 0 10px 12px; }
  .head { padding: 22px 10px 14px; }
  .sub { color: var(--muted); margin: 2px 0 0; font-size: 13px; }
  .item { display: flex; gap: 11px; align-items: center; padding: 9px 10px; border-radius: 8px; cursor: pointer; transition: background .15s; }
  .item:hover { background: var(--hover); } .item.on { background: rgba(255, 255, 255, .06); }
  .txt { display: flex; flex-direction: column; min-width: 0; flex: 1; }
  .title { font-weight: 500; font-size: 13px; }
  .small { font-size: 12px; } .pad { padding: 8px 10px; }
  .x { background: none; border: 0; color: var(--faint); opacity: 0; display: grid; place-items: center; padding: 4px; border-radius: 6px; }
  .item:hover .x { opacity: 1; }
  .x:hover { color: var(--bad); background: var(--tint-bad); }
  .main { min-width: 0; }
</style>
