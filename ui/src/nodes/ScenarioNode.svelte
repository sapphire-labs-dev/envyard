<script>
  import { Handle, Position } from '@xyflow/svelte';
  let { data } = $props();
  // keyword as written (keeps "Then not": a forbidden call must not read as an expected one)
  const keyword = (st) => st.text.match(/^(Mock|Fault|Restart|Given|Wait until|When|Then not|Then)\b/)?.[1] || st.role;
  const rest = (st) => st.text.replace(/^(Mock|Fault|Restart|Given|Wait until|When|Then not|Then)\s+/, '');
</script>

<div class="scn {data.status}">
  <Handle type="target" position={Position.Left} />
  <div class="head">
    <span class="dot {data.status}"></span>
    <span class="name">{data.name}</span>
  </div>
  <ul>
    {#each data.steps as st (st.line)}
      <li class={st.status} title={st.msg || st.text}>
        <span class="dot {st.status}"></span>
        <span class="kw" class:not={keyword(st) === 'Then not'}>{keyword(st)}</span>
        <span class="txt">{rest(st)}</span>
      </li>
    {/each}
  </ul>
</div>

<style>
  .scn { width: 380px; padding: 11px 13px; border-radius: 10px; background: var(--card); border: 1px solid var(--line);
    transition: border-color .3s; }
  .head { display: flex; align-items: center; gap: 8px; margin-bottom: 7px; }
  .name { font-weight: 500; font-size: 12.5px; }
  ul { list-style: none; margin: 0; padding: 0; display: grid; gap: 3px; }
  li { display: flex; align-items: center; gap: 7px; font-size: 11px; min-width: 0; }
  li .dot { width: 5px; height: 5px; box-shadow: none; }
  .kw { color: var(--faint); width: 50px; flex: none; font-weight: 500; }
  .kw.not { color: var(--bad); }
  .txt { color: var(--faint); white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
  li.passed .txt { color: var(--muted); }
  li.running .txt { color: var(--fg); }
  li.failed .txt { color: var(--bad); }
  .scn.running { border-color: rgba(76, 201, 232, .45); }
  .scn.passed { border-color: rgba(74, 222, 155, .3); }
  .scn.failed { border-color: rgba(242, 116, 116, .5); }
  .scn.pending { opacity: .65; }
</style>
