package server

import "html/template"

// pages are the only ones that are not of the UI of a team.
var pages = template.Must(template.New("page").Parse(`<!doctype html>
<html lang="en"><head><meta charset="UTF-8"><meta name="viewport" content="width=device-width, initial-scale=1.0"><title>Envyard</title>
<style>
  body { margin: 0; min-height: 100vh; display: grid; place-content: center; background: #050816; color: #e6ebf5; font: 14px system-ui, sans-serif; }
  main { width: 320px; display: grid; gap: 14px; }
  h1 { margin: 0; font-size: 22px; }
  input, button, a.team { box-sizing: border-box; width: 100%; padding: 10px 12px; border-radius: 8px; border: 1px solid #2a3350; background: #0b1024;
    color: inherit; font: inherit; text-decoration: none; display: block; text-align: left; }
  button { cursor: pointer; text-align: center; } a.team:hover, button:hover { border-color: #4c9dff; }
  .bad { color: #f27474; margin: 0; } .muted { color: #a5b1cc; margin: 0; }
</style></head><body><main>
<h1>Envyard</h1>
{{if .User}}
  <p class="muted">{{.User}}, choose a team:</p>
  {{range .Teams}}<a class="team" href="/t/{{.}}/">{{.}}</a>{{else}}<p class="bad">You are in no team.</p>{{end}}
  <form method="post" action="/logout"><button>Log out</button></form>
{{else}}
  {{if .Wrong}}<p class="bad">This token is not valid.</p>{{end}}
  <form method="post" action="/login" style="display:grid;gap:10px">
    <input type="password" name="token" placeholder="Your token" autocomplete="current-password" aria-label="Your token" autofocus required>
    <button>Log in</button>
  </form>
{{end}}
</main></body></html>`))
