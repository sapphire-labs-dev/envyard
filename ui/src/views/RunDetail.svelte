<script>
  // One run, live or finished: pipeline, report and log.
  import { untrack } from 'svelte';
  import Pipeline from './Pipeline.svelte';
  import ReportView from './ReportView.svelte';
  import { get, post, stream } from '../lib/api.js';
  import { derive } from '../lib/pipeline.js';

  let { id = $bindable(), workspace, onend, onrerun, initialTab = '' } = $props();

  let run = $state(null);
  let log = $state('');
  let tab = $state('pipeline');
  let error = $state('');
  let logEl = $state();
  let cancelling = $state(false);

  $effect(() => {
    const runId = id;
    let stop = () => {};
    run = null; log = ''; error = ''; cancelling = false;
    get(`api/runs/${runId}`).then((r) => {
      if (runId !== id) return;
      run = { ...r, events: [] };
      tab = untrack(() => initialTab) || (r.report ? 'report' : 'pipeline');
      stop = stream(runId, {
        start: (s) => { run = { ...run, status: s.status, started: s.started }; },
        log: (text) => { log += text; },
        event: (ev) => { run.events = [...run.events, ev]; },
        end: async (s) => {
          const full = await get(`api/runs/${runId}`);
          if (runId !== id) return;
          run = full;
          if (full.report && !untrack(() => initialTab)) tab = 'report';
          untrack(() => onend?.(s));
        },
      });
    }).catch((e) => (error = e.message));
    return () => stop();
  });

  // the end of the run comes through the stream
  async function cancel() {
    cancelling = true;
    try {
      await post(`api/runs/${id}/cancel`, {});
    } catch {
      cancelling = false; // it had just ended
    }
  }

  // working copies (--local a=../a) are only known to the command line
  const again = $derived(run && run.request.kind === 'test' && !live && !run.request.local?.some((l) => l.includes('=')));

  // the scenarios that failed here, with the same options
  const rerun = () => start({ scenarios: run.report.Flows.flatMap((f) => f.Cases.filter((c) => !c.OK).map((c) => `${c.File}:${c.Line}`)) });
  async function start(options) {
    try {
      const started = await post('api/runs', { ...run.request, failed: false, ...options });
      onrerun ? onrerun(started.id) : (id = started.id);
    } catch (e) { error = e.message; }
  }

  // keep the log scrolled to the bottom while it grows
  $effect(() => {
    log;
    if (logEl && tab === 'log') requestAnimationFrame(() => (logEl.scrollTop = logEl.scrollHeight));
  });

  const flows = $derived(run && workspace ? derive(run, workspace) : []);
  const kinds = { test: 'Test', up: 'Up', down: 'Down', publish: 'Publish' };
  const status = { queued: 'Queued', running: 'Running', passed: 'Passed', failed: 'Failed', cancelled: 'Cancelled' };
  const live = $derived(run?.status === 'running' || run?.status === 'queued');
  const took = $derived(run?.ended ? `${Math.round((new Date(run.ended) - new Date(run.started)) / 1000)}s` : '');
</script>

{#if error}
  <p class="bad pad">{error}</p>
{:else if run}
  <div class="detail">
    <header>
      <div class="title">
        <h2>{kinds[run.request.kind]}{run.request.flow ? ` · ${run.request.flow}` : run.request.kind === 'test' ? ' · all flows' : ''}</h2>
        <span class="badge {run.status === 'running' ? 'run' : run.status === 'passed' ? 'ok' : run.status === 'cancelled' ? '' : 'bad'}">
          <span class="dot {run.status}"></span>{status[run.status]}</span>
        {#if live}
          <button class="btn danger cancel" disabled={cancelling} onclick={cancel}>{cancelling ? 'Cancelling…' : 'Cancel'}</button>
        {:else if again && run.failed && run.report}
          <button class="btn cancel" onclick={rerun}>Run the failed ones again</button>
        {/if}
      </div>
      <div class="meta">
        {#if run.request.kind === 'test' && !live}
          <span>{run.passed} passed · {run.failed} failed</span>
        {/if}
        {#if took}<span>{took}</span>{/if}
        {#if run.by}<span>by {run.by}</span>{/if}
        <span class="mono">{run.id}</span>
      </div>
      <nav>
        <button class:on={tab === 'pipeline'} onclick={() => (tab = 'pipeline')}>Pipeline</button>
        <button class:on={tab === 'report'} disabled={!run.report} onclick={() => (tab = 'report')}>Report</button>
        <button class:on={tab === 'log'} onclick={() => (tab = 'log')}>Log</button>
      </nav>
    </header>
    {#if run.error}<p class="err">{run.error}</p>{/if}
    <div class="body">
      {#if tab === 'pipeline'}
        <Pipeline {flows} />
      {:else if tab === 'report' && run.report}
        <div class="scroll full"><ReportView report={run.report} runId={run.id}
          onrun={again ? (flow, c) => start({ flow, scenarios: [`${c.File}:${c.Line}`] }) : null} /></div>
      {:else}
        <pre class="log scroll full" bind:this={logEl}>{log || run.log || '(no output yet)'}</pre>
      {/if}
    </div>
  </div>
{:else}
  <p class="muted pad">Loading…</p>
{/if}

<style>
  .detail { display: flex; flex-direction: column; height: 100%; }
  header { display: grid; grid-template-columns: 1fr auto; grid-template-areas: "title nav" "meta nav"; gap: 4px 16px;
    align-items: center; padding: 20px 28px 16px; border-bottom: 1px solid var(--line); }
  .title { grid-area: title; display: flex; align-items: center; gap: 12px; }
  .title h2 { font-size: 18px; }
  .cancel { height: 26px; padding: 0 11px; font-size: 12.5px; }
  .cancel:disabled { opacity: .5; cursor: default; }
  .meta { grid-area: meta; display: flex; gap: 14px; font-size: 12.5px; color: var(--faint); }
  nav { grid-area: nav; display: flex; gap: 2px; border: 1px solid var(--line); padding: 3px; border-radius: 9px; }
  nav button { background: none; border: 0; height: 28px; padding: 0 13px; border-radius: 6px; color: var(--muted); font-weight: 500; font-size: 12.5px; }
  nav button:hover:not(:disabled) { color: var(--fg); }
  nav button.on { background: rgba(255, 255, 255, .07); color: var(--fg); }
  nav button:disabled { opacity: .35; cursor: default; }
  .err { margin: 0; padding: 10px 28px; color: var(--bad); background: var(--tint-bad); white-space: pre-wrap; font-size: 12.5px; }
  .body { flex: 1; min-height: 0; }
  .full { height: 100%; }
  .log { margin: 0; padding: 18px 28px; font-size: 12px; line-height: 1.6; color: #b9c3d9; white-space: pre-wrap; word-break: break-all; }
  .pad { padding: 28px; }
</style>
