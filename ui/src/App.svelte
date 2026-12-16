<script>
  import MapView from './views/MapView.svelte';
  import RunView from './views/RunView.svelte';
  import HistoryView from './views/HistoryView.svelte';
  import InsightsView from './views/InsightsView.svelte';
  import ScenariosView from './views/ScenariosView.svelte';
  import ClusterView from './views/ClusterView.svelte';
  import Search from './views/Search.svelte';
  import Icon from './lib/Icon.svelte';
  import { get, post } from './lib/api.js';

  let workspace = $state(null);
  let error = $state('');
  let cluster = $state(null);
  let info = $state({});
  // links: #/map?flow=orders, #/history?run=<id>&tab=pipeline
  const [initialView, query] = location.hash.slice(2).split('?');
  const params = new URLSearchParams(query || '');
  let view = $state(initialView || 'map');
  let current = $state(null); // run followed on the Run screen
  let selected = $state(params.get('run')); // run open in History
  let version = $state(0); // bumps when a run ends, to refresh lists

  function loadWorkspace() {
    get('api/workspace').then((w) => { workspace = w; error = ''; }).catch((e) => (error = e.message));
  }
  function loadCluster() {
    get('api/cluster').then((c) => (cluster = c)).catch(() => {});
  }
  loadWorkspace();
  loadCluster();
  get('api/info').then((i) => (info = i));
  $effect(() => { const t = setInterval(loadCluster, 4000); return () => clearInterval(t); });
  $effect(() => { if (location.hash.slice(2).split('?')[0] !== view) location.hash = `/${view}`; });

  function changed() { version++; loadCluster(); }

  const views = [['map', 'Map', 'map'], ['scenarios', 'Scenarios', 'list'], ['run', 'Run', 'play'], ['history', 'History', 'clock'],
    ['insights', 'Insights', 'chart'], ['cluster', 'Cluster', 'cluster']];

  let searching = $state(false);
  let focus = $state('');
  let flow = $state(params.get('flow') || '');
  function shortcut(e) {
    if ((e.ctrlKey || e.metaKey) && e.key.toLowerCase() === 'k') { e.preventDefault(); searching = !!workspace && !searching; }
  }
  function go(item) {
    searching = false; focus = item.focus || '';
    if (item.flow) flow = item.flow;
    view = item.view;
  }

  // starts a run from a page that is not the one of the runs, and shows it
  let failed = $state('');
  async function start(request) {
    failed = '';
    try {
      // as that flow ran the last time: what was built here, which versions. A working copy (a=../a) is only of that command
      const last = (await get('api/runs')).find((r) => r.request.kind === 'test' && (r.request.flow === request.flow || !r.request.flow))?.request;
      const { local = [], tags, refs, with: more, mock } = last || {};
      const run = await post('api/runs', { local: (local || []).filter((l) => !l.includes('=')), tags, refs, with: more, mock, ...request });
      current = run.id; view = 'run';
      changed();
    } catch (e) { failed = e.message; }
  }
</script>

<svelte:window onkeydown={shortcut} />
{#if searching}<Search {workspace} pages={views} ongo={go} onclose={() => (searching = false)} />{/if}

<div class="app">
  <aside class="sidebar">
    <a class="brand" href="#/map" onclick={() => (view = 'map')}>
      <img src="logo-nav.png" alt="Envyard · Sapphire Labs" />
    </a>

    {#if workspace}
      <div class="ws">
        <span class="label">Workspace</span>
        <span class="ws-name">{workspace.name}</span>
      </div>
    {/if}

    <nav>
      {#each views as [id, name, icon]}
        <button class:on={view === id} onclick={() => (view = id)}>
          <Icon name={icon} /> {name}
          {#if id === 'run' && cluster?.busy}<span class="dot running"></span>{/if}
        </button>
      {/each}
      <button onclick={() => (searching = true)} disabled={!workspace}><Icon name="search" /> Search <span class="faint small">Ctrl K</span></button>
    </nav>

    <div class="grow"></div>

    {#if cluster}
      <div class="status">
        <span class="label">Cluster</span>
        {#if cluster.problems?.length}
          <span class="line bad" title={cluster.problems.join('\n')}><span class="dot failed"></span>{cluster.problems[0]}</span>
        {:else if cluster.exists}
          <span class="line"><span class="dot ok"></span>kind-{cluster.name}</span>
          <span class="faint small">{cluster.activeFlow ? `flow ${cluster.activeFlow} deployed` : 'no flow deployed'}</span>
        {:else}
          <span class="line muted"><span class="dot"></span>not created yet</span>
        {/if}
        {#if cluster.busy}
          <button class="btn ghost small run-link" onclick={() => { current = cluster.busy; view = 'run'; }}>
            <span class="dot running"></span> Run in progress{cluster.queued ? ` · ${cluster.queued} waiting` : ''}
          </button>
        {/if}
      </div>
    {/if}
    {#if info.user}<a class="faint small teams" href="../../">{info.user} · all teams</a>{/if}
    <div class="foot faint">
      v{info.version || ''}
      <button class="btn ghost icon" title="Reload the workspace and its scenarios" onclick={loadWorkspace}><Icon name="refresh" /></button>
    </div>
  </aside>

  <main>
    {#if error}
      <div class="center"><p class="bad">{error}</p><button class="btn" onclick={loadWorkspace}>Try again</button></div>
    {:else if !workspace}
      <div class="center muted">Loading the workspace…</div>
    {:else if view === 'map'}
      {#key flow}<MapView {workspace} initialFlow={flow} />{/key}
    {:else if view === 'scenarios'}
      {#if failed}<p class="bad" style="padding: 10px 28px; margin: 0">{failed}</p>{/if}
      <ScenariosView {workspace} {version} {focus} onrun={start} onopen={(id) => { selected = id; view = 'history'; }} />
    {:else if view === 'cluster'}
      <ClusterView {cluster} />
    {:else if view === 'run'}
      <RunView {workspace} {cluster} {info} bind:current onchange={changed} />
    {:else if view === 'insights'}
      <InsightsView {version} onopen={(id) => { selected = id; view = 'history'; }} />
    {:else}
      <HistoryView {workspace} bind:selected {version} tab={params.get('tab') || ''} onchange={changed}
        onrerun={(id) => { current = id; view = 'run'; changed(); }} />
    {/if}
  </main>
</div>

<style>
  .app { display: grid; grid-template-columns: 232px 1fr; height: 100%; }
  .sidebar { display: flex; flex-direction: column; gap: 22px; padding: 18px 14px 12px; background: var(--sidebar);
    border-right: 1px solid var(--line); min-height: 0; }
  .brand { padding: 2px 6px; }
  .brand img { height: 26px; display: block; }
  .ws { display: flex; flex-direction: column; gap: 2px; padding: 0 8px; }
  .ws-name { font-weight: 600; }
  nav { display: flex; flex-direction: column; gap: 2px; }
  nav button { display: flex; align-items: center; gap: 10px; height: 34px; padding: 0 10px; border: 0; border-radius: 8px;
    background: none; color: var(--muted); font-weight: 500; text-align: left; transition: background .15s, color .15s; }
  nav button:hover { background: var(--hover); color: var(--fg); }
  nav button.on { background: rgba(255, 255, 255, .06); color: var(--fg); }
  nav button .dot { margin-left: auto; }
  .grow { flex: 1; }
  .status { display: flex; flex-direction: column; gap: 4px; padding: 12px; border: 1px solid var(--line); border-radius: 10px; }
  .line { display: flex; align-items: center; gap: 8px; font-size: 12.5px; word-break: break-word; }
  .small { font-size: 12px; }
  .run-link { justify-content: flex-start; padding: 0; height: 24px; color: var(--run); }
  .teams { padding: 0 8px; }
  .foot { display: flex; align-items: center; justify-content: space-between; font-size: 11.5px; padding: 0 6px; }
  .btn.icon { width: 28px; height: 28px; padding: 0; }
  main { min-width: 0; min-height: 0; overflow: hidden; }
  .center { height: 100%; display: grid; place-content: center; gap: 10px; text-align: center; }
</style>
