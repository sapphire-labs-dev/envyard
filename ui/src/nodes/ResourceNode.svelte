<script>
  import { Handle, Position } from '@xyflow/svelte';
  let { data } = $props();
</script>

<div class="res {data.kind}" class:off={data.off}>
  <Handle type="target" position={Position.Left} />
  <span class="kind">{data.kind === 'topic' ? 'topic' : 'infra'}</span>
  <span>{data.name}</span>
  <Handle type="source" position={Position.Right} />
</div>

<style>
  .res { display: flex; align-items: center; gap: 7px; padding: 4px 11px; font-size: 12px; border: 1px solid var(--line);
    background: var(--card); transition: opacity .3s; }
  .kind { font-size: 10px; text-transform: uppercase; letter-spacing: .06em; color: var(--faint); font-weight: 600; }
  .topic { border-radius: 999px; border-color: rgba(61, 220, 190, .35); }
  .topic .kind { color: var(--mint); }
  .infra { border-radius: 7px; }
  .off { opacity: .3; }
</style>
