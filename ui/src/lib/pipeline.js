// Turns a run's events into the state the pipeline draws: per flow, each stage and each scenario (with its
// lines) is pending, running, passed, failed, cancelled or skipped.

export const STAGES = [
  ['cluster', 'Cluster'], ['images', 'Images'], ['namespace', 'Namespace'],
  ['apply', 'Apply'], ['rollout', 'Rollouts'], ['run', 'Scenarios'],
];

const key = (file, name) => `${file}|${name}`;

// flowsOf: which flows the run covers, with their scenarios (from the workspace view).
export function flowsOf(request, workspace) {
  if (!workspace) return [];
  if (request.kind === 'down' || request.kind === 'publish') return [];
  const all = workspace.flows || [];
  return request.flow ? all.filter((f) => f.name === request.flow) : all;
}

export function derive(run, workspace) {
  const request = run.request;
  const flows = flowsOf(request, workspace).map((f) => ({
    name: f.name,
    plan: null,
    stages: Object.fromEntries(STAGES.map(([id]) => [id, { status: 'pending', msg: '' }])),
    scenarios: f.files.flatMap((file) => file.scenarios.map((s) => ({
      key: key(file.path, s.name), file: file.path, name: s.name, status: 'pending', msg: '',
      steps: s.steps.map((st) => ({ ...st, status: 'pending', msg: '' })),
    }))),
  }));
  if (request.kind === 'up') for (const f of flows) f.stages.run.status = 'skipped';
  if (request.skipDeploy) for (const f of flows) for (const [id] of STAGES.slice(0, 5)) f.stages[id].status = 'skipped';

  const byName = Object.fromEntries(flows.map((f) => [f.name, f]));
  for (const ev of run.events || []) {
    // the flows that share an environment are deployed at once
    const of = request.together && !byName[ev.flow] ? flows : [byName[ev.flow]].filter(Boolean);
    for (const f of of) {
      if (ev.type === 'plan') f.plan = ev.plan;
      else if (ev.type === 'stage') f.stages[ev.stage] = { status: ev.status, msg: ev.msg || '' };
    }
    const f = byName[ev.flow];
    if (f && ev.type === 'progress') {
      const p = ev.progress;
      const s = f.scenarios.find((x) => x.key === key(p.File, p.Scenario));
      if (!s) continue;
      if (p.Role === 'scenario') { s.status = p.Status; s.msg = p.Msg || ''; }
      else {
        const st = s.steps.find((x) => x.line === p.Line);
        if (st) { st.status = p.Status; st.msg = p.Msg || ''; }
      }
    }
  }
  // a run that ended leaves nothing "running"; what never started stays pending
  if (run.status && run.status !== 'running' && run.status !== 'queued') {
    const left = run.status === 'cancelled' ? 'cancelled' : 'failed';
    for (const f of flows) {
      for (const st of Object.values(f.stages)) if (st.status === 'running') st.status = left;
      for (const s of f.scenarios) {
        if (s.status === 'running') s.status = left;
        for (const st of s.steps) if (st.status === 'running') st.status = left;
      }
    }
  }
  return flows;
}

export function label(status) {
  return { pending: 'Waiting', running: 'Running', passed: 'Done', failed: 'Failed', cancelled: 'Cancelled', skipped: 'Skipped' }[status] || status;
}
