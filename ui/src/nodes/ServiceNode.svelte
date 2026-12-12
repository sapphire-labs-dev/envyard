<script>
  import { Handle, Position } from '@xyflow/svelte';
  let { data, selected } = $props();
</script>

<div class="svc {data.mode || ''}" class:selected>
  <Handle type="target" position={Position.Left} />
  <div class="top">
    <span class="name">{data.name}</span>
    {#if data.entry}<span class="badge accent" title="the flow's entrypoint">entry</span>{/if}
  </div>
  <div class="meta">
    {#if data.modeLabel}<span class="mode">{data.modeLabel}</span>{/if}
    {#if data.git}<span title={data.source}>git</span>{/if}
    {#if data.build}<span>{data.build}</span>{/if}
    <span>{data.port ? `:${data.port}` : 'worker'}</span>
  </div>
  <Handle type="source" position={Position.Right} />
</div>

<style>
  .svc { width: 190px; padding: 10px 13px; border-radius: 10px; background: var(--card); border: 1px solid var(--line-strong);
    transition: opacity .3s, border-color .3s, box-shadow .2s; }
  .svc:hover { border-color: rgba(165, 177, 204, .32); }
  .svc.selected { border-color: var(--accent); box-shadow: 0 0 0 3px var(--tint-accent); }
  .top { display: flex; justify-content: space-between; align-items: center; gap: 6px; }
  .name { font-weight: 600; font-size: 13px; }
  .badge { height: 18px; font-size: 10.5px; padding: 0 7px; }
  .meta { display: flex; gap: 8px; font-size: 11px; color: var(--faint); margin-top: 3px; flex-wrap: wrap; }
  .mode { font-weight: 500; }
  .real { border-color: rgba(74, 222, 155, .45); }
  .real .mode { color: var(--ok); }
  .mock { border-style: dashed; border-color: rgba(168, 147, 255, .5); }
  .mock .mode { color: var(--mock); }
  .off { opacity: .32; }
</style>
