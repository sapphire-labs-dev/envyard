<script>
  // Every scenario of the workspace as it is written, with how its last runs went. Any of them can run from here.
  import Icon from '../lib/Icon.svelte';
  import { get } from '../lib/api.js';

  let { workspace, version, focus = '', onrun, onopen } = $props();
  let filter = $state('');
  let past = $state({});
  let deployed = $state(false);

  $effect(() => {
    version;
    get('api/insights').then((i) => (past = Object.fromEntries(i.scenarios.map((s) => [s.key, s])))).catch(() => {});
  });
  $effect(() => {
    if (focus) requestAnimationFrame(() => document.getElementById(focus)?.scrollIntoView({ block: 'center' }));
  });

  const id = (file, s) => `${file.path}:${s.row || s.line}`;
  const has = (s, text) => !text || `${s.name} ${s.steps.map((st) => st.text).join(' ')}`.toLowerCase().includes(text.toLowerCase());
  const flows = $derived(workspace.flows
    .map((f) => ({ ...f, files: f.files.map((file) => ({ ...file, scenarios: file.scenarios.filter((s) => has(s, filter)) })).filter((x) => x.scenarios.length) }))
    .filter((f) => f.files.length));
  const run = (flow, scenarios) => onrun({ kind: 'test', flow, scenarios, skipDeploy: deployed });
</script>

<div class="view scroll">
  <header>
    <h1>Scenarios</h1>
    <input class="input find" bind:value={filter} placeholder="Filter by name or line" />
    <label class="muted"><input type="checkbox" bind:checked={deployed} /> Run against what is already deployed</label>
    <span class="faint small">Runs have the options of the last one of the flow</span>
  </header>

  {#each flows as f (f.name)}
    <div class="flow">
      <h3>{f.name}</h3>
      <button class="btn small" onclick={() => run(f.name, [])}><Icon name="play" size={12} /> Run the flow</button>
    </div>
    {#each f.files as file (file.path)}
      <p class="faint mono path">{file.path}</p>
      {#each file.scenarios as s (id(file, s))}
        {@const was = past[`${file.path}::${s.name}`]}
        <details class="case card" id={id(file, s)} open={focus === id(file, s)}>
          <summary>
            <span class="marks" title={was ? 'Its last runs, the newest on the right' : 'It did not run yet'}>
              {#each was?.results.slice(-15) || '' as r}<i class={r === 'p' ? 'p' : 'f'}></i>{/each}
            </span>
            <span class="name">{s.name}</span>
            {#if s.errors.length}<span class="badge bad">{s.errors.length} error{s.errors.length === 1 ? '' : 's'}</span>{/if}
            {#if was?.flaky}<span class="badge">flaky</span>{/if}
            {#if was?.lastMs}<span class="faint small">{(was.lastMs / 1000).toFixed(1)}s</span>{/if}
            <button class="btn small" disabled={!!s.errors.length} onclick={(e) => { e.preventDefault(); run(f.name, [id(file, s)]); }}>
              <Icon name="play" size={12} /> Run</button>
          </summary>
          <div class="body">
            {#each s.errors as m}<p class="bad small">{m}</p>{/each}
            <div class="lines mono">{#each s.steps as st}<span class="ln">{st.line}</span><span class={st.role}>{st.text}</span>{/each}</div>
            {#if was?.lastRun}<button class="btn ghost small" onclick={() => onopen(was.lastRun)}>Open its last run</button>{/if}
          </div>
        </details>
      {/each}
    {/each}
  {:else}
    <p class="muted">{filter ? 'No scenario has this text.' : 'The workspace has no scenario yet.'}</p>
  {/each}
</div>

<style>
  .view { height: 100%; padding: 22px 28px 40px; }
  header { display: flex; align-items: center; gap: 18px; margin-bottom: 8px; flex-wrap: wrap; }
  .find { width: 260px; }
  header label { display: flex; gap: 8px; align-items: center; font-size: 13px; }
  header label input { accent-color: var(--accent); }
  .flow { display: flex; align-items: center; gap: 14px; margin: 26px 0 2px; }
  .path { margin: 10px 0 4px; }
  .small { font-size: 12px; } .btn.small { height: 26px; padding: 0 10px; }
  .btn:disabled { opacity: .4; cursor: default; }
  .case { margin: 6px 0; background: transparent; }
  summary { cursor: pointer; padding: 8px 14px; display: flex; gap: 12px; align-items: center; list-style: none; }
  summary::-webkit-details-marker { display: none; }
  summary:hover { background: var(--hover); }
  .name { flex: 1; min-width: 0; font-weight: 500; overflow-wrap: anywhere; }
  .marks { display: flex; gap: 2px; min-width: 106px; }
  .marks i { width: 5px; height: 15px; border-radius: 2px; }
  .marks .p { background: var(--ok); opacity: .6; } .marks .f { background: var(--bad); }
  .body { padding: 4px 14px 12px; }
  .lines { display: grid; grid-template-columns: 44px 1fr; column-gap: 12px; margin: 6px 0; padding: 10px 0; border: 1px solid var(--line);
    border-radius: 8px; overflow-x: auto; color: var(--muted); white-space: pre-wrap; }
  .ln { text-align: right; color: var(--faint); }
  .when { color: var(--accent); }
</style>
