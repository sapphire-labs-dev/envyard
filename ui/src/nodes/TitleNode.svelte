<script>
  let { data } = $props();
</script>

<div class="title">
  <span class="kicker">Flow</span>
  <div class="name">{data.label}</div>
  {#if data.sub}<div class="sub">{data.sub}</div>{/if}
</div>

<style>
  .title { width: 300px; }
  .kicker { font-size: 10.5px; color: var(--faint); text-transform: uppercase; letter-spacing: .08em; font-weight: 600; }
  .name { font-size: 15px; font-weight: 600; letter-spacing: -0.015em; }
  .sub { font-size: 11.5px; color: var(--muted); }
</style>
