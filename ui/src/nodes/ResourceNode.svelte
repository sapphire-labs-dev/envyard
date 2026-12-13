<script>
  // A piece of infrastructure, or an address of a broker (a topic, an exchange or a queue), with the logo of its technology.
  import { Handle, Position } from '@xyflow/svelte';
  import { TECH } from '../lib/tech.js';
  let { data } = $props();
  const tech = $derived(TECH[data.tech]);
</script>

<div class="res" class:infra={data.kind === 'infra'} class:off={data.off} style:--tech={tech?.color}
  title={data.kind === 'infra' ? tech?.label : `${tech?.label} ${data.kind}`}>
  <Handle type="target" position={Position.Left} />
  {#if tech}<svg viewBox="0 0 24 24" aria-hidden="true"><path d={tech.path} /></svg>{/if}
  {#if data.kind === 'infra'}
    <span class="name">{tech?.label ?? data.name}</span>
  {:else}
    <span class="kind">{data.kind}</span><span>{data.name}</span>
  {/if}
  <Handle type="source" position={Position.Right} />
</div>

<style>
  .res { --tech: var(--faint); display: flex; align-items: center; gap: 7px; padding: 5px 12px; font-size: 12px; white-space: nowrap;
    border: 1px solid color-mix(in srgb, var(--tech) 42%, transparent); border-radius: 999px; background: var(--card); transition: opacity .3s; }
  svg { width: 15px; height: 15px; flex: none; fill: var(--tech); }
  .kind { font-size: 10px; text-transform: uppercase; letter-spacing: .06em; color: var(--tech); font-weight: 600; }
  .infra { border-radius: 9px; padding: 8px 14px; background: color-mix(in srgb, var(--tech) 9%, var(--card)); }
  .infra svg { width: 20px; height: 20px; }
  .name { font-weight: 600; font-size: 12.5px; }
  .off { opacity: .3; }
</style>
