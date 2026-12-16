<script>
  // A finished test run: per scenario, its lines and the sequence diagram of what really happened.
  import Icon from '../lib/Icon.svelte';
  import { get } from '../lib/api.js';
  let { report, runId, onrun = null } = $props();
  let open = $state({});

  // arrows in the diagram link to their event: open it instead of navigating
  function follow(e) {
    const a = e.target.closest('a');
    if (!a) return;
    e.preventDefault();
    const id = a.getAttribute('href').slice(1);
    open[id] = true;
    requestAnimationFrame(() => document.getElementById(id)?.scrollIntoView({ behavior: 'smooth', block: 'center' }));
  }
  let copied = $state('');
  async function copyBug(c) {
    const { markdown } = await get(`api/runs/${runId}/bug?scenario=${encodeURIComponent(`${c.File}::${c.Name}`)}`);
    await navigator.clipboard.writeText(markdown);
    copied = c.ID;
    setTimeout(() => (copied = ''), 2000);
  }
  // the last messages that were seen, when something about them may be why it failed
  const messages = (c) => (c.OK ? [] : (c.Events || []).filter((e) => e.Topic).slice(-5));

  // The log of a service by stage: from a When to the next one. Each line starts with its time.
  let stage = $state({});
  const whens = (c) => c.Steps.filter((s) => s.Role === 'when' && !s.Skipped);
  function part(c, text) {
    const all = whens(c);
    const n = stage[c.ID];
    if (n === undefined || !all[n]) return text;
    const from = n ? new Date(all[n].At) : 0;
    const to = all[n + 1] ? new Date(all[n + 1].At) : Infinity;
    let inside = false;
    return text.split('\n').filter((line) => {
      const at = Date.parse(line.slice(0, line.indexOf(' ')).replace(/(\.\d{3})\d+/, '$1'));
      if (!Number.isNaN(at)) inside = at >= from && at < to;
      return inside;
    }).join('\n') || '(nothing in this stage)';
  }
  const short = (digest) => digest.replace('sha256:', '').slice(0, 12);
  const verdicts = { trigger: 'trigger', verified: 'verified', forbidden: 'forbidden', unverified: 'not verified' };
</script>

<div class="report">
  <div class="tiles">
    <div class="tile"><span>Scenarios</span><b>{report.Total}</b></div>
    <div class="tile ok"><span>Passed</span><b>{report.Passed}</b></div>
    <div class="tile" class:bad={report.Failed}><span>Failed</span><b>{report.Failed}</b></div>
    <div class="tile"><span>Duration</span><b>{report.Duration}</b></div>
    <a class="btn open" href={`api/runs/${runId}/report.html`} target="_blank"><Icon name="external" size={14} /> Open HTML report</a>
  </div>

  {#each report.Flows as f}
    <h3>Flow {f.Name} <span class="faint small">{f.Passed} passed · {f.Failed} failed</span></h3>
    {#if f.Versions?.length}
      <details class="ev"><summary class="muted">Versions</summary>
        <pre>{f.Versions.map((v) => `${v.Service}  ${v.Image}  ${short(v.Digest || '')}`).join('\n')}</pre>
      </details>
    {/if}
    {#each f.Cases as c (c.ID)}
      <details class="case card" open={!c.OK}>
        <summary>
          <span class="badge {c.OK ? 'ok' : 'bad'}">{c.OK ? 'Passed' : 'Failed'}</span>
          <span class="name">{c.Name}</span> <span class="faint small mono">{c.File}:{c.Line} · {c.Duration}</span>
        </summary>
        <div class="body">
          {#if onrun}
            <button class="btn small copy" onclick={() => onrun(f.Name, c)}>Run only this one</button>
          {/if}
          {#if !c.OK}
            <button class="btn small copy" onclick={() => copyBug(c)}>{copied === c.ID ? 'Copied' : 'Copy as a bug report'}</button>
          {/if}
          {#if c.Failures?.length}
            <ul class="fail">{#each c.Failures as m}<li>{m}</li>{/each}</ul>
          {/if}
          {#each c.Notes || [] as n}<p class="muted note">{n}</p>{/each}
          <div class="steps mono">
            {#each c.Steps as st}
              <div class="step {st.Role}">
                <span class="ln">{st.Line}</span>
                <span class={st.OK ? 'ok' : st.Skipped ? 'faint' : 'bad'}>{st.OK ? '✓' : st.Skipped ? '–' : '✗'}</span>
                <span class="txt">{st.Text}</span>
                {#if st.Msg && !st.OK}<span class="msg">{st.Msg}</span>{/if}
                {#if st.Seen}<details class="seen"><summary>{st.OK ? 'what it got' : 'the last answer'}</summary><pre>{st.Seen}</pre></details>{/if}
              </div>
            {/each}
          </div>
          {#if messages(c).length}
            <details class="ev last" open><summary>The last messages that were seen</summary>
              {#each messages(c) as m}
                <p class="label">{m.From} → {m.Topic} {#if m.Where}<span class="faint">{m.Where}</span>{/if}
                  <span class={m.Verdict}>{verdicts[m.Verdict]}</span></p>
                <pre>{m.Error || m.Request}</pre>
              {/each}
            </details>
          {/if}
          <div class="legend">
            <span class="trigger">━ trigger</span><span class="verified">━ verified</span>
            <span class="forbidden">━ forbidden</span><span class="unverified">━ happened, nobody checked</span>
          </div>
          <!-- svelte-ignore a11y_click_events_have_key_events, a11y_no_static_element_interactions -->
          <div class="diagram" onclick={follow}>{@html c.Diagram}</div>
          <div class="events">
            {#each c.Events || [] as ev (ev.ID)}
              <details class="ev" id={ev.ID} bind:open={open[ev.ID]}>
                <summary>
                  <span class={ev.Verdict}>●</span> {ev.N}. {ev.Title}
                  {#if ev.Status}<span class="muted">→ {ev.Status}{ev.Stubbed ? ' (mock)' : ''}</span>{/if}
                  <span class="faint small">{verdicts[ev.Verdict]}{ev.Lines ? ` · line ${ev.Lines}` : ''}</span>
                </summary>
                {#if ev.Where}<p class="faint small">{ev.Where}</p>{/if}
                {#if ev.Error}<p class="bad">{ev.Error}</p>{/if}
                {#if ev.Request}<p class="label">Sent</p><pre>{ev.Request}</pre>{/if}
                {#if ev.Response}<p class="label">Response</p><pre>{ev.Response}</pre>{/if}
              </details>
            {/each}
            {#if c.Logs?.length && whens(c).length > 1}
              <p class="stages small muted">Logs of
                <button class:on={stage[c.ID] === undefined} onclick={() => (stage[c.ID] = undefined)}>everything</button>
                {#each whens(c) as w, n}<button class:on={stage[c.ID] === n} title={w.Text} onclick={() => (stage[c.ID] = n)}>the When of line {w.Line}</button>{/each}
              </p>
            {/if}
            {#each c.Logs || [] as l}
              <details class="ev"><summary>Log of {l.Service} while it ran</summary><pre>{part(c, l.Text)}</pre></details>
            {/each}
          </div>
        </div>
      </details>
    {/each}
  {/each}
</div>

<style>
  .report { padding: 24px 28px 40px; max-width: 1200px; }
  .tiles { display: flex; gap: 12px; align-items: stretch; flex-wrap: wrap; margin-bottom: 26px; }
  .tile { display: flex; flex-direction: column; gap: 2px; padding: 12px 18px; border: 1px solid var(--line); border-radius: 10px; min-width: 130px; }
  .tile b { font-size: 22px; font-weight: 600; letter-spacing: -0.02em; } .tile span { font-size: 12px; color: var(--muted); }
  .tile.ok b { color: var(--ok); } .tile.bad b { color: var(--bad); }
  .open { margin-left: auto; align-self: center; }
  h3 { margin: 22px 0 10px; display: flex; gap: 10px; align-items: baseline; }
  .small { font-size: 12px; font-weight: 400; }
  .case { margin: 10px 0; background: transparent; }
  .case > summary { cursor: pointer; padding: 12px 16px; display: flex; gap: 12px; align-items: center; list-style: none; }
  .case > summary::-webkit-details-marker { display: none; }
  .case > summary:hover { background: var(--hover); }
  .case[open] > summary { border-bottom: 1px solid var(--line); }
  .name { font-weight: 500; }
  .body { padding: 16px; }
  .fail { color: var(--bad); white-space: pre-wrap; margin: 0 0 14px; padding: 10px 14px 10px 30px; background: var(--tint-bad); border-radius: 8px; font-size: 12.5px; }
  .steps { border: 1px solid var(--line); border-radius: 8px; padding: 10px 0; font-size: 12px; overflow-x: auto; }
  .step { display: grid; grid-template-columns: 44px 18px 1fr; padding: 1px 10px; }
  .step .ln { color: var(--faint); text-align: right; padding-right: 10px; }
  .step .txt { color: var(--muted); }
  .step .msg { grid-column: 3; color: var(--bad); white-space: pre-wrap; }
  .seen { grid-column: 3; color: var(--faint); } .seen summary { cursor: pointer; }
  .seen pre { white-space: pre-wrap; margin: 4px 0; max-height: 240px; overflow: auto; color: var(--muted); }
  .note { margin: 0 0 8px; font-size: 12.5px; }
  .last { margin-top: 12px; }
  .stages { display: flex; gap: 6px; align-items: center; margin: 14px 0 6px; flex-wrap: wrap; }
  .stages button { background: none; border: 1px solid var(--line-strong); border-radius: 6px; padding: 2px 8px; color: var(--muted); }
  .stages button.on { color: var(--fg); background: var(--tint-accent); }
  .copy { float: right; margin: 0 0 10px 10px; }
  .step.when .txt { color: var(--accent); }
  .legend { display: flex; gap: 18px; font-size: 12px; margin: 18px 0 8px; flex-wrap: wrap; }
  .diagram { overflow-x: auto; border: 1px solid var(--line); border-radius: 8px; padding: 8px; }
  .diagram :global(svg.seq text) { fill: var(--fg); font: 12px Inter, system-ui, "Segoe UI", sans-serif; text-anchor: middle; }
  .diagram :global(svg.seq .lane rect) { fill: var(--card); stroke: var(--line-strong); }
  .diagram :global(svg.seq .lane.by rect) { fill: var(--tint-accent); stroke: rgba(76, 157, 255, .4); }
  .diagram :global(svg.seq .lane.topic rect) { fill: rgba(61, 220, 190, .08); stroke: rgba(61, 220, 190, .35); }
  .diagram :global(svg.seq .name) { font-weight: 600; }
  .diagram :global(svg.seq .mode) { fill: var(--muted); font-size: 10.5px; }
  .diagram :global(svg.seq .life) { stroke: var(--line-strong); stroke-dasharray: 3 4; }
  .diagram :global(svg.seq .arrow) { stroke-width: 1.6; fill: none; }
  .diagram :global(svg.seq .label) { font-size: 11.5px; fill: var(--fg); }
  .diagram :global(svg.seq .status) { fill: var(--muted); }
  .diagram :global(svg.seq .status.err) { fill: var(--bad); font-weight: 600; }
  .diagram :global(svg.seq a:hover .label) { text-decoration: underline; }
  .diagram :global(svg.seq .head) { stroke: none; }
  .report :global(.trigger) { stroke: var(--accent); fill: var(--accent); color: var(--accent); }
  .report :global(.verified) { stroke: var(--ok); fill: var(--ok); color: var(--ok); }
  .report :global(.forbidden) { stroke: var(--bad); fill: var(--bad); color: var(--bad); }
  .report :global(.unverified) { stroke: var(--faint); fill: var(--faint); color: var(--muted); }
  .events { margin-top: 12px; }
  details.ev { border-top: 1px solid var(--line); padding: 7px 2px; }
  details.ev > summary { cursor: pointer; font-size: 12.5px; }
  details.ev .label { margin: 10px 0 4px; }
  details.ev pre { border: 1px solid var(--line); border-radius: 8px; padding: 10px; max-height: 300px; overflow: auto; font-size: 12px; margin: 0; }
</style>
