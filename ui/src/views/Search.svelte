<script>
  // Ctrl+K: go to a scenario, a flow, a service or a page by a part of its name.
  let { workspace, pages, ongo, onclose } = $props();
  let text = $state('');
  let at = $state(0);
  let input = $state();
  $effect(() => input?.focus());

  const all = $derived([
    ...pages.map(([view, name]) => ({ kind: 'page', name, view })),
    ...workspace.flows.map((f) => ({ kind: 'flow', name: f.name, view: 'map', flow: f.name })),
    ...workspace.flows.flatMap((f) => f.files.flatMap((file) => file.scenarios.map((s) =>
      ({ kind: 'scenario', name: s.name, note: f.name, view: 'scenarios', focus: `${file.path}:${s.row || s.line}` })))),
    ...workspace.services.map((s) => ({ kind: 'service', name: s.name, view: 'map' })),
  ]);
  const words = $derived(text.toLowerCase().split(/\s+/).filter(Boolean));
  const found = $derived(all.filter((i) => words.every((w) => `${i.kind} ${i.name} ${i.note || ''}`.toLowerCase().includes(w))).slice(0, 12));

  function key(e) {
    if (e.key === 'Escape') onclose();
    else if (e.key === 'ArrowDown') at = Math.min(at + 1, found.length - 1);
    else if (e.key === 'ArrowUp') at = Math.max(at - 1, 0);
    else if (e.key === 'Enter' && found[at]) ongo(found[at]);
    else return;
    e.preventDefault();
  }
</script>

<!-- svelte-ignore a11y_click_events_have_key_events, a11y_no_static_element_interactions -->
<div class="back" onclick={onclose}>
  <div class="box card" role="dialog" aria-label="Search" tabindex="-1" onclick={(e) => e.stopPropagation()}>
    <input class="input" bind:this={input} bind:value={text} oninput={() => (at = 0)} onkeydown={key} placeholder="Scenario, flow, service or page" />
    {#each found as i, n}
      <button class:on={n === at} onclick={() => ongo(i)} onmouseenter={() => (at = n)}>
        <span class="faint">{i.kind}</span> {i.name} {#if i.note}<span class="faint">{i.note}</span>{/if}
      </button>
    {:else}<p class="faint">Nothing has this name.</p>{/each}
  </div>
</div>

<style>
  .back { position: fixed; inset: 0; background: rgba(0, 0, 0, .55); z-index: 50; display: grid; justify-items: center; align-items: start; padding-top: 12vh; }
  .box { width: min(620px, 90vw); padding: 10px; display: flex; flex-direction: column; }
  .box .input { height: 40px; font-size: 14px; margin-bottom: 6px; }
  button { display: flex; gap: 12px; background: none; border: 0; text-align: left; padding: 8px 10px; border-radius: 7px; font-size: 13px; }
  button.on { background: rgba(255, 255, 255, .07); }
  p { padding: 6px 10px; margin: 0; }
</style>
