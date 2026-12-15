<script>
  // What the last runs have in common, and how much of the contracts the scenarios touch.
  import { get } from '../lib/api.js';

  let { version, onopen } = $props();
  let tab = $state('runs');
  let insights = $state(null);
  let coverage = $state(null);
  let error = $state('');

  $effect(() => {
    version;
    get('/api/insights').then((i) => (insights = i)).catch((e) => (error = e.message));
    get('/api/coverage').then((c) => (coverage = c)).catch((e) => (error = e.message));
  });

  const flaky = $derived(insights?.scenarios.filter((s) => s.flaky) ?? []);
  const slower = $derived(insights?.scenarios.filter((s) => s.slower && !s.flaky) ?? []);
  const failing = $derived(insights?.scenarios.filter((s) => !s.flaky && s.results.endsWith('f')) ?? []);
  const name = (key) => key.slice(key.indexOf('::') + 2);
  const file = (key) => key.slice(0, key.indexOf('::'));
  const secs = (ms) => `${(ms / 1000).toFixed(1)}s`;
  const count = (s, what) => s.items.filter((i) => !i.unknown && (!what || i[what])).length;
</script>

{#snippet scenario(s, note)}
  <button class="row" onclick={() => onopen(s.lastRun)} title="Open its last run">
    <span class="marks" aria-label={`last results: ${s.results}`}>
      {#each s.results as r}<i class={r === 'p' ? 'p' : 'f'}></i>{/each}
    </span>
    <span class="name">{name(s.key)} <span class="faint small mono">{file(s.key)}</span></span>
    <span class="muted small">{note}</span>
  </button>
{/snippet}

<div class="view scroll">
  <header>
    <h1>Insights</h1>
    <nav>
      <button class:on={tab === 'runs'} onclick={() => (tab = 'runs')}>Runs</button>
      <button class:on={tab === 'coverage'} onclick={() => (tab = 'coverage')}>Contract coverage</button>
    </nav>
  </header>
  {#if error}<p class="bad">{error}</p>{/if}

  {#if tab === 'runs' && insights}
    <p class="muted">The last {insights.runs} test run{insights.runs === 1 ? '' : 's'}.</p>
    <h3>Flaky</h3>
    {#each flaky as s}{@render scenario(s, `${s.band}: changed in ${Math.round(s.rate * 100)}% of its runs`)}
    {:else}<p class="faint">No scenario went from passing to failing and back.</p>{/each}
    {#if failing.length}
      <h3>Failing</h3>
      {#each failing as s}{@render scenario(s, '')}{/each}
    {/if}
    {#if slower.length}
      <h3>Slower than usual</h3>
      {#each slower as s}{@render scenario(s, `${secs(s.lastMs)}; usually ${secs(s.medianMs)}`)}{/each}
    {/if}
    {#if insights.causes.length}
      <h3>Failures by cause</h3>
      {#each insights.causes as c}
        <button class="row" onclick={() => onopen(c.lastRun)} title={c.example}>
          <span class="badge">{c.times}×</span>
          <span class="name mono small">{c.signature}</span>
          <span class="muted small">{c.category} · {c.scenarios.length} scenario{c.scenarios.length === 1 ? '' : 's'}</span>
        </button>
      {/each}
    {/if}
  {:else if tab === 'coverage' && coverage}
    <p class="muted">Declared: a scenario has a line for it. Observed: it happened in the last runs, in a service that ran for real.</p>
    {#each coverage as s}
      <details class="svc" open={coverage.length < 4}>
        <summary><b>{s.name}</b>
          <span class="muted small">{count(s)} in the contract · {count(s, 'declared')} declared · {count(s, 'observed')} observed</span></summary>
        {#if s.problem}<p class="bad">{s.problem}</p>{/if}
        <table>
          <tbody>
            {#each s.items as i}
              <tr>
                <td class="mono">{i.kind === 'http' ? `${i.name} → ${i.status}` : `${i.kind} ${i.name}`}
                  {#if i.unknown}<span class="badge bad">not in the contract</span>{/if}</td>
                <td class={i.declared ? 'ok' : 'faint'}>{i.declared ? '✓ declared' : '– not declared'}</td>
                <td class={i.observed ? 'ok' : 'faint'}>{i.observed ? '✓ observed' : '– not observed'}</td>
              </tr>
            {/each}
          </tbody>
        </table>
      </details>
    {/each}
  {:else if !error}<p class="muted">Loading…</p>{/if}
</div>

<style>
  .view { height: 100%; padding: 22px 28px 40px; }
  header { display: flex; align-items: center; gap: 24px; margin-bottom: 14px; }
  nav { display: flex; gap: 2px; border: 1px solid var(--line); padding: 3px; border-radius: 9px; }
  nav button { background: none; border: 0; height: 28px; padding: 0 13px; border-radius: 6px; color: var(--muted); font-weight: 500; font-size: 12.5px; }
  nav button.on { background: rgba(255, 255, 255, .07); color: var(--fg); }
  h3 { margin: 26px 0 8px; }
  .row { display: flex; align-items: center; gap: 14px; width: 100%; padding: 9px 12px; border: 0; border-bottom: 1px solid var(--line);
    background: none; color: var(--fg); text-align: left; font-size: 13px; }
  .row:hover { background: var(--hover); }
  .name { flex: 1; min-width: 0; overflow-wrap: anywhere; }
  .small { font-size: 12px; }
  .marks { display: flex; gap: 2px; min-width: 90px; }
  .marks i { width: 5px; height: 15px; border-radius: 2px; }
  .marks .p { background: var(--ok); opacity: .6; } .marks .f { background: var(--bad); }
  .svc { border: 1px solid var(--line); border-radius: 10px; padding: 10px 16px; margin: 10px 0; }
  .svc summary { cursor: pointer; }
  table { width: 100%; border-collapse: collapse; margin-top: 8px; font-size: 12.5px; }
  td { padding: 5px 8px 5px 0; border-top: 1px solid var(--line); }
</style>
