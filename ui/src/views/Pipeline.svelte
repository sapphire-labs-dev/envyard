<script>
  // The run as a CI-like pipeline: per flow, the deploy stages, then one card per scenario whose lines light up
  // as they are verified.
  import { SvelteFlow, Controls, Background } from '@xyflow/svelte';
  import StageNode from '../nodes/StageNode.svelte';
  import ScenarioNode from '../nodes/ScenarioNode.svelte';
  import TitleNode from '../nodes/TitleNode.svelte';
  import { STAGES } from '../lib/pipeline.js';

  let { flows } = $props();
  const nodeTypes = { stage: StageNode, scenario: ScenarioNode, title: TitleNode };

  const STAGE_W = 138, SCN_X = STAGE_W * STAGES.length + 50, GAP = 14;
  const color = { passed: 'rgba(74, 222, 155, .55)', failed: 'rgba(242, 116, 116, .7)', running: 'var(--run)' };

  function build(flows) {
    const nodes = [], edges = [];
    let top = 0;
    for (const f of flows) {
      const id = (s) => `${f.name}/${s}`;
      const real = f.plan ? Object.entries(f.plan.services).filter(([, m]) => m.startsWith('real')).length : 0;
      const mocks = f.plan ? Object.keys(f.plan.services).length - real : 0;
      nodes.push({ id: id('title'), type: 'title', position: { x: 0, y: top }, draggable: false, selectable: false,
        data: { label: f.name, sub: f.plan ? `${real} real · ${mocks} mocked · ${f.plan.skipped?.length || 0} left out` : '' } });
      const rowTop = top + 50;
      let y = rowTop;
      const heights = f.scenarios.map((s) => 46 + s.steps.length * 18);
      const scnTotal = heights.reduce((a, b) => a + b + GAP, -GAP);
      const stageY = rowTop + Math.max(0, scnTotal / 2 - 28);
      STAGES.forEach(([sid, lbl], i) => {
        const st = f.stages[sid];
        nodes.push({ id: id(sid), type: 'stage', position: { x: i * STAGE_W, y: stageY }, draggable: false,
          data: { label: lbl, status: st.status, msg: st.msg } });
        if (i > 0) {
          const prev = f.stages[STAGES[i - 1][0]];
          edges.push({ id: id(`e${i}`), source: id(STAGES[i - 1][0]), target: id(sid), animated: st.status === 'running',
            style: `stroke: ${color[prev.status] || 'rgba(165,177,204,.22)'}; stroke-width: 1.5px;` });
        }
      });
      f.scenarios.forEach((s, i) => {
        nodes.push({ id: id(`s${i}`), type: 'scenario', position: { x: SCN_X, y }, draggable: false, data: s });
        edges.push({ id: id(`es${i}`), source: id('run'), target: id(`s${i}`), animated: s.status === 'running',
          style: `stroke: ${color[s.status] || 'rgba(165,177,204,.22)'}; stroke-width: 1.5px;` });
        y += heights[i] + GAP;
      });
      top = Math.max(y, stageY + 80) + 40;
    }
    return { nodes, edges };
  }

  let nodes = $state.raw([]);
  let edges = $state.raw([]);
  $effect(() => {
    const g = build(flows);
    nodes = g.nodes;
    edges = g.edges;
  });
</script>

<div class="pipe">
  {#if flows.length}
    <SvelteFlow bind:nodes bind:edges {nodeTypes} fitView fitViewOptions={{ padding: 36, maxZoom: 1.1 }} minZoom={0.2} nodesConnectable={false} elementsSelectable={false}>
      <Controls showLock={false} />
      <Background gap={24} size={1} />
    </SvelteFlow>
  {:else}
    <p class="muted pad">This operation has no pipeline: follow it in the log.</p>
  {/if}
</div>

<style>
  .pipe { height: 100%; min-height: 320px; }
  .pad { padding: 20px; }
</style>
