<script>
  import { Handle, Position } from '@xyflow/svelte';
  import { label } from '../lib/pipeline.js';
  let { data } = $props();
</script>

<div class="stage {data.status}" title={data.msg}>
  <Handle type="target" position={Position.Left} />
  <span class="dot {data.status}"></span>
  <div>
    <div class="name">{data.label}</div>
    <div class="sub">{label(data.status)}</div>
  </div>
  <Handle type="source" position={Position.Right} />
</div>

<style>
  .stage { display: flex; align-items: center; gap: 9px; width: 116px; padding: 8px 11px; border-radius: 10px;
    background: var(--card); border: 1px solid var(--line); transition: border-color .3s, background .3s; }
  .name { font-weight: 500; font-size: 12.5px; }
  .sub { font-size: 11px; color: var(--faint); }
  .running { border-color: rgba(76, 201, 232, .45); background: linear-gradient(var(--tint-run), var(--tint-run)), var(--card); }
  .running .sub { color: var(--run); }
  .failed { border-color: rgba(242, 116, 116, .5); }
  .failed .sub { color: var(--bad); }
  .skipped, .pending { opacity: .55; }
</style>
