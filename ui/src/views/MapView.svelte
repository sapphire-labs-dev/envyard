<script>
  // The workspace as a map: services, who calls whom (HTTP), what they publish and read (topics, exchanges and queues) and the
  // infra they need. Choosing a flow paints the plan: what runs for real, what becomes a mock, what is left out.
  import { untrack } from 'svelte';
  import { SvelteFlow, Controls, Background, MiniMap, MarkerType } from '@xyflow/svelte';
  import dagre from '@dagrejs/dagre';
  import ServiceNode from '../nodes/ServiceNode.svelte';
  import ResourceNode from '../nodes/ResourceNode.svelte';
  import { get } from '../lib/api.js';
  import { TECH, kindOf } from '../lib/tech.js';

  let { workspace, initialFlow = '' } = $props();
  const nodeTypes = { service: ServiceNode, resource: ResourceNode };

  let flow = $state(untrack(() => initialFlow)); // only the first value: then the select drives it
  let plan = $state(null);
  let planError = $state('');
  let selected = $state(null);

  $effect(() => {
    const f = flow;
    plan = null; planError = '';
    if (!f) return;
    // services without a published image can only be built here
    const participants = workspace.flows.find((x) => x.name === f)?.participants || [];
    const local = workspace.services.filter((s) => !s.image && participants.includes(s.name)).map((s) => s.name);
    get(`/api/plan?flow=${encodeURIComponent(f)}&local=${encodeURIComponent(local.join(','))}`).then((p) => { if (flow === f) plan = p; })
      .catch((e) => (planError = e.message));
  });

  function modeOf(name) {
    if (!plan) return {};
    const m = plan.services[name];
    if (!m) return { mode: 'off', modeLabel: 'left out' };
    if (m.startsWith('real')) return { mode: 'real', modeLabel: m.includes('local') ? 'real · local build' : 'real · image' };
    return { mode: 'mock', modeLabel: m.includes('WireMock') ? 'mock · WireMock' : 'mock · Prism' };
  }

  const dim = 'opacity: .2;';
  const addressWidth = (a) => 70 + 7 * (kindOf(a).length + a.name.length);
  const idOf = (a) => `${a.broker}:${a.name}`;
  const names = (list) => list.map((a) => `${a.name} (${TECH[a.broker].label})`).join(', ');
  function build(ws, plan) {
    const g = new dagre.graphlib.Graph();
    g.setGraph({ rankdir: 'LR', nodesep: 30, ranksep: 96 });
    g.setDefaultEdgeLabel(() => ({}));
    const nodes = [], edges = [];
    const inPlan = (name) => !plan || !!plan.services[name];
    const add = (n, w, h) => { nodes.push(n); g.setNode(n.id, { width: w, height: h }); };
    const link = (e) => { if (edges.some((x) => x.id === e.id)) return; edges.push(e); g.setEdge(e.source, e.target); };
    const used = new Set();
    const address = (a) => {
      const id = 't:' + idOf(a);
      if (!used.has(id)) {
        used.add(id);
        add({ id, type: 'resource', position: { x: 0, y: 0 }, data: { kind: kindOf(a), tech: a.broker, name: a.name, id: idOf(a) } }, addressWidth(a), 30);
      }
      return id;
    };
    const arrow = { type: MarkerType.ArrowClosed, width: 14, height: 14, color: 'rgba(165,177,204,.45)' };

    // topics make cycles (request and reply): the layout starts them at the first node, so APIs go before workers
    for (const s of [...ws.services].sort((a, b) => !a.port - !b.port)) {
      add({ id: s.name, type: 'service', position: { x: 0, y: 0 },
        data: { ...s, ...modeOf(s.name), entry: plan?.entrypoint === s.name } }, 190, 58);
      for (const c of s.calls || []) {
        const live = plan && inPlan(s.name) && inPlan(c);
        link({ id: `${s.name}->${c}`, source: s.name, target: c, label: 'HTTP', animated: !!live, markerEnd: arrow,
          style: plan && !live ? dim : '' });
      }
      const topics = [...(s.publishes || []).map((t) => [t, true]), ...(s.consumes || []).map((t) => [t, false])];
      for (const [t, publishes] of topics) {
        const topic = address(t);
        for (const from of t.feeds || []) {
          link({ id: `${idOf(from)}>>${idOf(t)}`, source: address(from), target: topic, markerEnd: { ...arrow, color: 'rgba(61,220,190,.6)' },
            style: `stroke-dasharray: 5 4; stroke: rgba(61,220,190,.5); ${plan && !inPlan(s.name) ? dim : ''}` });
        }
        link({ id: `${s.name}${publishes ? '=>' : '<='}${idOf(t)}`, source: publishes ? s.name : topic, target: publishes ? topic : s.name,
          markerEnd: { ...arrow, color: 'rgba(61,220,190,.6)' },
          style: `stroke-dasharray: 5 4; stroke: rgba(61,220,190,.5); ${plan && !inPlan(s.name) ? dim : ''}` });
      }
      for (const i of s.infra || []) {
        if (topics.some(([t]) => t.broker === i)) continue; // its topics and queues already say it uses the broker
        if (!used.has('i:' + i)) {
          used.add('i:' + i);
          add({ id: 'i:' + i, type: 'resource', position: { x: 0, y: 0 }, data: { kind: 'infra', tech: i, name: i } }, 130, 38);
        }
        link({ id: `${s.name}~${i}`, source: s.name, target: 'i:' + i,
          style: `stroke-dasharray: 2 4; ${plan && !inPlan(s.name) ? dim : ''}` });
      }
    }
    if (plan) {
      for (const n of nodes) {
        if (n.type !== 'resource') continue;
        const { kind, name, id } = n.data;
        const off = kind === 'infra' ? !plan.infra?.includes(name)
          : !ws.services.some((s) => inPlan(s.name) && [...s.publishes, ...s.consumes, ...s.consumes.flatMap((c) => c.feeds)].some((a) => idOf(a) === id));
        n.data = { ...n.data, off };
      }
    }
    dagre.layout(g);
    for (const n of nodes) {
      const p = g.node(n.id);
      n.position = { x: p.x - p.width / 2, y: p.y - p.height / 2 };
    }
    return { nodes, edges };
  }

  let nodes = $state.raw([]);
  let edges = $state.raw([]);
  $effect(() => {
    const g = build(workspace, plan);
    nodes = g.nodes;
    edges = g.edges;
  });

  const svc = $derived(selected && workspace.services.find((s) => s.name === selected));
  const flowInfo = $derived(workspace.flows.find((f) => f.name === flow));
  const errors = $derived((workspace.diagnostics || []).filter((d) => !d.warning).length);
</script>

<div class="map">
  <div class="page">
    <header class="page-head">
      <div>
        <h1>Map</h1>
        <p class="sub">{workspace.services.length} services · {workspace.flows.length} flows · click a service for details</p>
      </div>
      <div class="tools">
        {#if plan}
          <span class="legend"><i class="real"></i>real <i class="mock"></i>mock <i class="off"></i>left out</span>
        {/if}
        <select class="input" bind:value={flow}>
          <option value="">Whole architecture</option>
          {#each workspace.flows as f}<option value={f.name}>Plan of flow “{f.name}”</option>{/each}
        </select>
      </div>
    </header>
    {#if planError}<p class="bad pad">{planError}</p>{/if}
    <div class="page-body graph">
      <SvelteFlow bind:nodes bind:edges {nodeTypes} fitView fitViewOptions={{ padding: 48 }} minZoom={0.2} nodesConnectable={false}
        onnodeclick={({ node }) => (selected = node.type === 'service' ? node.id : null)}
        onpaneclick={() => (selected = null)}>
        <Controls showLock={false} />
        <Background gap={24} size={1} />
        <MiniMap pannable zoomable bgColor="#070B1D" maskColor="rgba(6,9,24,.65)" nodeColor="#1a2246" />
      </SvelteFlow>
    </div>
  </div>

  <aside class="side scroll">
    {#if svc}
      <span class="label">Service</span>
      <h2>{svc.name}</h2>
      <dl>
        <dt>Source</dt><dd class="mono">{svc.source}</dd>
        {#if svc.image}<dt>Image</dt><dd class="mono">{svc.image}:{svc.tag}</dd>{/if}
        {#if svc.build}<dt>Build</dt><dd>{svc.build}</dd>{/if}
        <dt>Port</dt><dd>{svc.port || 'none (worker)'}</dd>
        {#if svc.openapi}<dt>HTTP contract</dt><dd class="mono">{svc.openapi}</dd>{/if}
        <dt>Calls</dt><dd>{svc.calls.join(', ') || '—'}</dd>
        <dt>Publishes</dt><dd>{names(svc.publishes) || '—'}</dd>
        <dt>Reads</dt><dd>{names(svc.consumes) || '—'}</dd>
        <dt>Infra</dt><dd>{svc.infra.map((i) => TECH[i]?.label ?? i).join(', ') || '—'}</dd>
        {#if svc.port}<dt>Mockable</dt><dd>{svc.mockable ? 'yes' : 'no (no contract)'}</dd>{/if}
      </dl>
    {:else if flowInfo}
      <span class="label">Flow</span>
      <h2>{flowInfo.name}</h2>
      {#if flowInfo.errors}<p class="bad">{flowInfo.errors} error(s) in the scenarios</p>{/if}
      {#each plan?.warnings || [] as w}<p class="warn">{w}</p>{/each}
      {#each flowInfo.files as file}
        <p class="mono faint file">{file.path}</p>
        <ul class="scenarios">
          {#each file.scenarios as s}<li>{s.name}<span class="faint"> · {s.steps.length} lines</span></li>{/each}
        </ul>
      {/each}
    {:else}
      <span class="label">Workspace</span>
      <h2>{workspace.name}</h2>
      {#if workspace.errors?.length}
        <h3 class="sec">Workspace errors</h3>
        {#each workspace.errors as e}<p class="bad small">{e}</p>{/each}
      {/if}
      <h3 class="sec">Scenario check</h3>
      {#if errors === 0}
        <p class="check"><span class="badge ok">passing</span> every scenario matches its contracts</p>
      {:else}
        <p class="check"><span class="badge bad">{errors} error(s)</span></p>
      {/if}
      {#each workspace.diagnostics || [] as d}
        <div class="diag {d.warning ? 'warn' : 'bad'}"><span class="mono">{d.file}:{d.line}</span>{d.msg}</div>
      {/each}
    {/if}
  </aside>
</div>

<style>
  .map { display: grid; grid-template-columns: 1fr 320px; height: 100%; }
  .page-head { justify-content: space-between; }
  .page-head p { margin: 2px 0 0; }
  .tools { display: flex; gap: 16px; align-items: center; }
  .graph { position: relative; border-top: 1px solid var(--line); }
  .legend { display: flex; gap: 6px; align-items: center; font-size: 12px; color: var(--muted); }
  .legend i { width: 10px; height: 10px; border-radius: 3px; display: inline-block; margin-left: 8px; border: 1.5px solid; }
  .legend .real { border-color: var(--ok); } .legend .mock { border-color: var(--mock); border-style: dashed; }
  .legend .off { border-color: var(--faint); opacity: .5; }
  .side { border-left: 1px solid var(--line); padding: 22px 20px; display: flex; flex-direction: column; gap: 4px; }
  .side h2 { margin-bottom: 14px; font-size: 17px; }
  .sec { margin: 18px 0 8px; font-size: 12.5px; color: var(--muted); font-weight: 500; }
  dl { display: grid; grid-template-columns: auto 1fr; gap: 9px 14px; font-size: 12.5px; margin: 0; }
  dt { color: var(--faint); } dd { margin: 0; word-break: break-all; }
  .small { font-size: 12px; } .pad { padding: 0 28px; }
  .file { margin: 10px 0 4px; }
  .scenarios { margin: 0 0 8px; padding-left: 16px; font-size: 12.5px; }
  .scenarios li { margin: 3px 0; }
  .check { display: flex; gap: 8px; align-items: center; font-size: 12.5px; color: var(--muted); margin: 0; }
  .diag { font-size: 12px; padding: 8px 10px; border-radius: 8px; background: var(--tint-bad); margin-top: 6px; display: grid; gap: 2px; }
  .diag.warn, .warn { color: var(--pending); }
</style>
