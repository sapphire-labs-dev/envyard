<script>
  // The pods of the environment, to look at: why one does not start is usually here.
  import { get } from '../lib/api.js';

  let { cluster } = $props();
  let pods = $state(null);
  let error = $state('');

  function refresh() {
    get('api/pods').then((p) => { pods = p; error = ''; }).catch((e) => (error = e.message));
  }
  $effect(() => { refresh(); const t = setInterval(refresh, 4000); return () => clearInterval(t); });

  function age(iso) {
    const s = Math.max(0, (Date.now() - new Date(iso)) / 1000);
    return s < 90 ? `${Math.round(s)}s` : s < 5400 ? `${Math.round(s / 60)}m` : s < 172800 ? `${Math.round(s / 3600)}h` : `${Math.round(s / 86400)}d`;
  }
  const short = (image) => image.split('/').pop();
</script>

<div class="view scroll">
  <h1>Cluster</h1>
  <p class="muted">{cluster?.exists ? `kind-${cluster.name}${cluster.activeFlow ? ` · flow ${cluster.activeFlow}` : ''}` : 'The cluster does not exist yet: it is created by the first run.'}</p>
  {#if error}<p class="bad">{error}</p>{/if}
  {#if pods?.length}
    <table>
      <thead><tr><th>Service</th><th>State</th><th>Restarts</th><th>Age</th><th>Image</th></tr></thead>
      <tbody>
        {#each pods as p (p.name)}
          <tr>
            <td><b>{p.service}</b><br /><span class="faint mono">{p.name}</span></td>
            <td><span class="dot {p.ready ? 'ok' : p.state === 'Running' || p.state === 'Pending' || p.state === 'ContainerCreating' ? 'running' : 'failed'}"></span>
              {p.state}{p.ready ? '' : ', not ready'}
              {#if p.lastEnd}<br /><span class="bad small">the last one ended: {p.lastEnd}</span>{/if}</td>
            <td class={p.restarts ? 'bad' : 'muted'}>{p.restarts}</td>
            <td class="muted">{age(p.started)}</td>
            <td class="mono" title={p.image}>{short(p.image)}</td>
          </tr>
          {#if p.warnings.length && !p.ready}
            <tr class="why"><td colspan="5">{#each p.warnings as w}<p>{w}</p>{/each}</td></tr>
          {/if}
        {/each}
      </tbody>
    </table>
  {:else if pods && cluster?.exists}<p class="faint">Nothing is deployed.</p>{/if}
</div>

<style>
  .view { height: 100%; padding: 22px 28px 40px; }
  table { width: 100%; border-collapse: collapse; font-size: 13px; }
  th { text-align: left; color: var(--muted); font-weight: 500; font-size: 12px; padding: 6px 12px 6px 0; }
  td { padding: 10px 12px 10px 0; border-top: 1px solid var(--line); vertical-align: top; }
  .dot { margin-right: 6px; }
  .small { font-size: 12px; }
  .why td { border: 0; padding-top: 0; } .why p { margin: 2px 0; color: var(--pending); font-size: 12px; white-space: pre-wrap; }
</style>
