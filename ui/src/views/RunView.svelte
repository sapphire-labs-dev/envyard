<script>
  // Start an operation (test, up, down) and follow it.
  import RunDetail from './RunDetail.svelte';
  import { post } from '../lib/api.js';

  let { workspace, cluster, info = {}, current = $bindable(), onchange } = $props();

  let kind = $state('test');
  let flow = $state('');
  let local = $state([]);
  let tag = $state('');
  let refs = $state('');
  let reset = $state(false);
  let skipBuild = $state(false);
  let skipDeploy = $state(false);
  let together = $state(false);
  let failed = $state(false);
  let error = $state('');
  let busy = $derived(!!cluster?.busy);

  const services = $derived(workspace.services.map((s) => s.name));
  const kinds = $derived([
    ['test', 'Test', 'Deploy each flow and run its scenarios.'],
    ['up', 'Up', 'Deploy a flow and leave it running.'],
    ['down', 'Down', info.user ? 'Delete the environment of the team.' : 'Delete the kind cluster and everything in it.'],
  ]);

  function toggle(name) {
    local = local.includes(name) ? local.filter((n) => n !== name) : [...local, name];
  }

  // "payments=pr-42, main" -> { payments: "pr-42", "": "main" }
  function pairs(text, bare) {
    const out = {};
    for (const part of text.split(',').map((s) => s.trim()).filter(Boolean)) {
      const [k, v] = part.includes('=') ? part.split('=') : [bare, part];
      if (k !== undefined) out[k.trim()] = v.trim();
    }
    return out;
  }

  async function start() {
    error = '';
    if (kind === 'down' && !confirm(info.user ? 'Delete the environment of the team? Its data will be lost.' : `Delete the cluster '${workspace.cluster}'? Everything in it will be lost.`)) return;
    try {
      const req = { kind, flow, local, reset, skipBuild, skipDeploy, failed: failed && kind === 'test', together: together && kind === 'test' && !flow, tags: pairs(tag, ''), refs: pairs(refs) };
      const run = await post('api/runs', req);
      current = run.id;
      onchange?.();
    } catch (e) {
      error = e.message;
    }
  }
  const action = $derived({ test: 'Run tests', up: 'Deploy flow', down: info.user ? 'Delete environment' : 'Delete cluster' }[kind]);
</script>

<div class="runview">
  <form class="form scroll" onsubmit={(e) => { e.preventDefault(); start(); }}>
    <div>
      <h1>Run</h1>
      <p class="sub">{kinds.find((k) => k[0] === kind)[2]}</p>
    </div>
    <div class="seg">
      {#each kinds as [k, l]}
        <button type="button" class:on={kind === k} onclick={() => (kind = k)}>{l}</button>
      {/each}
    </div>

    {#if kind === 'test' || kind === 'up'}
      <label class="field"><span class="label">Flow</span>
        <select class="input" bind:value={flow}>
          {#if kind === 'test'}<option value="">All flows</option>{:else}<option value="" disabled>Choose a flow…</option>{/if}
          {#each workspace.flows as f}<option value={f.name}>{f.name}{f.errors ? ` (${f.errors} error)` : ''}</option>{/each}
        </select>
      </label>
    {/if}

    {#if kind !== 'down'}
      {#if info.builds !== false}<div class="field">
        <span class="label">Build locally</span>
        <div class="chips">
          {#each services as s}
            <button type="button" class="chip" class:sel={local.includes(s)} onclick={() => toggle(s)}>{s}</button>
          {/each}
        </div>
        <span class="hint">The others use their published images.</span>
      </div>{/if}
      <label class="field"><span class="label">Image tag</span>
        <input class="input" bind:value={tag} placeholder="payments=1.4.2" />
      </label>
    {/if}

    {#if kind === 'test' || kind === 'up'}
      <label class="field"><span class="label">Git refs</span>
        <input class="input" bind:value={refs} placeholder="payments=feature-x" />
      </label>
      <div class="checks">
        <label><input type="checkbox" bind:checked={skipBuild} /> Reuse local builds</label>
        {#if kind === 'test' && !flow && workspace.flows.length > 1}
          <label><input type="checkbox" bind:checked={together} /> One environment for all flows</label>
        {/if}
        {#if kind === 'test'}
          <label><input type="checkbox" bind:checked={failed} /> Only what failed the last time</label>
          <label><input type="checkbox" bind:checked={skipDeploy} /> Run against what is already deployed</label>
          <label><input type="checkbox" bind:checked={reset} /> Reset state before every scenario</label>
        {/if}
      </div>
    {/if}

    <button class="btn {kind === 'down' ? 'danger' : 'primary'} go" disabled={kind === 'up' && !flow}>
      {busy ? `${action} (after ${cluster.queued ? `${cluster.queued + 1} runs` : 'the current run'})` : action}
    </button>
    {#if error}<p class="bad small">{error}</p>{/if}
  </form>

  <section class="live">
    {#if current}
      <RunDetail bind:id={current} {workspace} onend={onchange} />
    {:else}
      <div class="empty">
        <img class="hero" src="icon.png" alt="" />
        <p class="big">Nothing running yet</p>
        <p class="muted">Pick what to run on the left. Each stage lights up as it starts,<br />and every <b>Then</b> line turns green once it is verified.</p>
      </div>
    {/if}
  </section>
</div>

<style>
  .runview { display: grid; grid-template-columns: 340px 1fr; height: 100%; }
  .form { border-right: 1px solid var(--line); padding: 22px 24px; display: flex; flex-direction: column; gap: 20px; }
  .sub { color: var(--muted); margin: 2px 0 0; font-size: 13px; }
  .field { display: flex; flex-direction: column; gap: 7px; }
  .hint { font-size: 12px; color: var(--faint); }
  .seg { display: grid; grid-template-columns: repeat(3, 1fr); border: 1px solid var(--line); border-radius: 9px; padding: 3px; }
  .seg button { background: none; border: 0; height: 28px; border-radius: 6px; color: var(--muted); font-size: 12.5px; font-weight: 500; }
  .seg button:hover { color: var(--fg); }
  .seg button.on { background: rgba(255, 255, 255, .07); color: var(--fg); }
  .chips { display: flex; flex-wrap: wrap; gap: 6px; }
  .chip { height: 28px; padding: 0 11px; border-radius: 7px; border: 1px solid var(--line-strong); background: none; color: var(--muted);
    font-size: 12.5px; transition: all .15s; }
  .chip:hover { color: var(--fg); }
  .chip.sel { color: var(--fg); background: var(--tint-accent); border-color: rgba(76, 157, 255, .55); }
  .checks { display: flex; flex-direction: column; gap: 9px; }
  .checks label { display: flex; align-items: center; gap: 9px; font-size: 13px; color: var(--fg); }
  .checks input { accent-color: var(--accent); width: 14px; height: 14px; }
  .go { height: 36px; }
  .live { min-width: 0; }
  .empty { height: 100%; display: grid; place-content: center; justify-items: center; text-align: center; padding: 30px; }
  .hero { width: 72px; height: 72px; border-radius: 18px; margin-bottom: 20px; opacity: .9; }
  .big { font-size: 16px; font-weight: 600; margin: 0 0 6px; }
  .empty .muted { margin: 0; font-size: 13px; }
  .small { font-size: 12px; }
</style>
