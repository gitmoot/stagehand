# stagehand

stagehand is a small scheduled pipeline runner. A pipeline is a YAML file describing a set of
stages and how they depend on each other (a DAG). stagehand runs the stages in order on a
schedule or on demand, and keeps a record of every run. When a stage fails, the run stops and
waits; you fix the problem and resume it.

- It is one static Go binary (no cgo) with one SQLite file for state.
- It needs no GitHub, daemon fleet or org registry.
- It is the pipeline runner from [Gitmoot](https://github.com/gitmoot/gitmoot) (`gitmoot pipeline`),
  extracted so a production job can depend on it without depending on Gitmoot.

> **Status:** v1 is in progress ([epic #2](https://github.com/gitmoot/stagehand/issues/2)).
> Shell stages, schedules, run records, resume, status, and omp agent stages (with a usage cap
> and checked JSON output) work today. Agent stages run in sandboxd VMs; deployment is tracked
> in #7–#8.

## Install

```sh
CGO_ENABLED=0 go build -trimpath -o /usr/local/bin/stagehand ./cmd/stagehand
stagehand version
```

## A pipeline

```yaml
name: nightly-export
description: Export the rows to research and summarise them
schedule:
  interval: 24h          # how often
  jitter: 10m            # random delay added to each run, 0..jitter
  at: "2026-11-08T03:00:00+01:00"   # optional anchor: runs at at + k*interval
env_file: /etc/stagehand/nightly.env   # KEY=VALUE secrets, must be chmod 600
env: {LIMIT: "50"}                     # non-secret defaults
stages:
  - id: export
    cmd: ./export.sh --limit "$LIMIT" --out "$STAGEHAND_WORK/rows.json"
    cwd: /srv/app
    timeout: 10m
    retry: 1
    env_keys: [DB_URL, LIMIT]
  - id: summary
    needs: [export]
    cmd: jq length "$STAGEHAND_WORK/rows.json"
```

### Top-level keys

| Key | Meaning |
|---|---|
| `name` | Pipeline name: lowercase letters, digits, `.`, `_`, `-` |
| `description` | Free text |
| `schedule.interval` | Go duration, at least `1m`. Without a schedule, the pipeline runs only on demand |
| `schedule.jitter` | Random extra delay before each due time, from 0 up to (not including) `jitter`. Must be smaller than `interval` |
| `schedule.at` | RFC 3339 time. Due times become `at + k*interval` |
| `events.max_queued` | Opt in to event triggers; at most this many events wait (see [Starting pipelines from events](#starting-pipelines-from-events)) |
| `max_running` | How many runs of this pipeline may be running at once, 1 to 64 (default 1; see "Runs at once" under [How a run works](#how-a-run-works)) |
| `max_runs_per_day` | How many runs may start per UTC day, at least 1. Left out: no ceiling (see "Runs per day" under [How a run works](#how-a-run-works)) |
| `env_file` | Absolute path to a `KEY=VALUE` file of secrets. It must be private (mode `0600`) |
| `env` | Non-secret default values |
| `user` | The account the shell stages run as (see [Stages under their own account](#stages-under-their-own-account)). Left out: the runner's own, usually root |
| `stages` | The stages |

### Stage keys

| Key | Meaning |
|---|---|
| `id` | Stage name, unique within the pipeline |
| `needs` | Stages that must succeed before this one starts |
| `cmd` | Shell command, run as `sh -c` |
| `cwd` | Absolute working directory. Default: the run's work directory |
| `timeout` | Time limit, as a Go duration. Default: `1h` for shell stages |
| `retry` | How many extra attempts a failed stage gets (0–10). A failed attempt is re-run immediately, with no delay. A usage limit never uses it (see [How a run works](#how-a-run-works)) |
| `on_fail` | `continue`: once its retries are spent, a failure does not park the run (see [How a run works](#how-a-run-works)). Unset: it parks the run |
| `env_keys` | Variables the stage may see, taken from `env_file` first, then `env`. Nothing else is passed |

Agent stage keys (`agent: omp`):

| Key | Meaning |
|---|---|
| `agent` | `omp` |
| `model`, `effort` | omp `--model` and `--thinking` (`off`, `minimal`, `low`, `medium`, `high`, `xhigh`, `max`, `auto`) |
| `prompt` or `prompt_file` | The instructions. `prompt_file` is resolved relative to the spec's directory and must be a regular file, not a symlink |
| `inputs` | Files from `$STAGEHAND_WORK` copied into the agent's working directory, each a regular file of at most 64 MiB. A stage with neither `read` nor `grep` gets their text in its prompt instead (see [Agent stages](#agent-stages)) |
| `output` | Required. File in `$STAGEHAND_WORK` that the **runner** writes from the agent's final answer, which must be JSON |
| `tools` | Read-only omp tools: `read` (also opens web addresses, see `web`), `web_search`, `grep`, `glob`. Left out: `read, web_search`. An empty list (`tools: []`): no tools at all, so the agent sees only its prompt and omp's own text (see [Agent stages](#agent-stages)). `tools:` without a value is an error |
| `max_cost` | Required. Usage cap per attempt, in omp's list-price units (USD for API pricing) |
| `max_calls` | The most model calls one attempt may make, at least 1. Left out: no cap (see [Agent stages](#agent-stages)) |
| `max_attempts` | The most attempts of the stage in one run, at least 1, whatever starts them. Left out: no cap (see [Agent stages](#agent-stages)) |
| `max_output_tokens` | The most output tokens one model call may ask for when it leaves the runner, at least 1; the omp auth-gateway adds an allowance for thinking. Only with `model: anthropic/<model>`. Left out: omp's own value, 128,000 for current Claude models (see [Agent stages](#agent-stages)) |
| `search_engine` | The one engine `web_search` asks: `parallel` or `exa`. Left out: omp tries its engines one after the other until one answers (see [Agent stages](#agent-stages)) |
| `web` | `false`: the agent's VM has no internet, only the model gateway. Not together with `web_search`. Left out: the VM reaches the internet (see [Agent stages](#agent-stages)) |
| `system_prompt` | Replaces omp's general coding-assistant text in front of the prompt. Left out: omp's text stays (see [Agent stages](#agent-stages)) |
| `timeout` | Required for agent stages |

Agent stages take no `cwd` or `env_keys`: the agent receives no environment and no secrets.

Unknown keys are errors, so a typo fails when you add the pipeline instead of being silently
ignored.

### Stages under their own account

With `user: some-account`, the pipeline's shell stages run with that account's uid and group and with
no other groups. They get its `HOME`, `USER` and `LOGNAME`. The account must exist, must not be root,
and the runner must run as root; otherwise `add` refuses the pipeline.

- **What it may use of stagehand's files:** this run's work folder, its result files and its event
  file, which all belong to it. Other runs, waiting events, the logs and the database stay closed to
  it. `STAGEHAND_EVENT_FILE` is then a copy of the payload, made afresh for every stage.
- **What the runner takes back:** `inputs` and result files must belong to the account.
- **What it may use on the rest of the host:** whatever the host gives that account. stagehand does not
  hide files every account can read, block the network, or limit CPU and disk. Give the account rights
  to `cwd`, to the programs it starts, and to every other file it needs.
- **Secrets:** the runner reads `env_file` with its own rights and passes on only the `env_keys` of
  the stage.
- **The home folder:** the first run with a `user` makes the home and its `runs/` folder passable
  (`0711`, not listable) and closes everything else in the home to other accounts, on every stage
  start. Keep nothing there that other accounts need.
- Give each such pipeline its own account. Two pipelines with the same one can read each other's runs.
- Agent stages are not affected; the files they write belong to the account.

### Agent stages

An agent stage runs omp headless:

```
omp -p --mode=json --no-session --no-skills --no-rules --no-extensions --no-lsp --no-pty --no-tools --tools=<tools> …
```

- **The agent writes nothing.** It has only the read-only tools the stage lists: `--no-tools`
  switches off everything omp would add by itself. The runner takes its final
  message, accepts either pure JSON or a single fenced block, and writes that as `output`. An
  answer that is not valid JSON fails the stage, and nothing is written. A leftover output from
  an earlier attempt is deleted before the stage starts.
- **Inputs:** with `read` or `grep`, the agent opens its `inputs` itself. Without either, for example
  with `tools: []`, the runner puts their text in the prompt, between tags the text cannot forge,
  and says that it is data.
  - The files must be UTF-8 text without NUL bytes, and the whole prompt at most 96 KiB. Otherwise
    the stage fails without a model call.
  - A few characters in the text are written as JSON escapes (`@` as `\u0040`), because omp acts on
    some text in a prompt itself, tools or not: it opens each `@path`, `^provider/model` names a
    model, and icon-font (private-use) characters and `⟦` make it add instructions. The agent is
    told so, and in its JSON answer the escapes are the plain characters again. For such a stage a
    small omp settings file goes along that switches omp's keywords (`ultrathink` and the like) off.
  - Your own `prompt` is not changed, so leave `@path` out of it.
- **Web search:** the search words go unmasked to a search engine, and what it finds goes to the
  model. omp tries Parallel first; when an engine fails it goes on to the next: the model's own
  provider, then Exa, Firecrawl, Startpage, DuckDuckGo, Google and others. So the receiver can
  change from call to call. With `search_engine: parallel` (or `exa`) only that engine is asked,
  and when it fails the agent is told that the search failed. One exception stays: words that
  search only `site:news.ycombinator.com` go to Hacker News' own search (`hn.algolia.com`) first.
  `read` is not bound by this: it opens the address the agent gives it.
- **Success is read from omp's event stream, not its exit code.** omp exits 0 even when a turn
  fails. A failed turn, a retry omp gave up on, a cut-off answer or a stream with no final
  `agent_end` all fail the stage.
- **Usage cap:** the runner adds up `usage.cost.total` from every assistant message and stops
  omp as soon as the total passes `max_cost`. The stage then fails with `over budget`, and the
  cost so far is recorded. The cap can be overshot by up to the cost of one model call.
- **Usage record:** `show <run-id> --json` has a `usage` object on every agent attempt, next to its
  cost and tokens. It is kept when an event run's files are deleted.
  - `complete`: every call the run gateway forwarded either was refused (a 4xx answer) or is in the
    attempt's cost and tokens. When it is `false`, those may be too low, for example because a call
    was cut off or answered with a 5xx, or because omp knows no price for the model.
    - Not visible here: when a provider's answer breaks off before its first text, omp's auth-gateway
      asks again by itself and reports only the last answer. What the broken ones used is missing
      from the totals even when `complete` is `true`. `provider_requests` is then higher than
      `model_calls`.
  - `model_calls`: how many calls the run gateway forwarded; `null` with the `local` executor, which
    does not count them.
  - `models_called`: the models omp's auth-gateway says it called, empty when it does not say. This
    repeats the model that was asked for; `answered_by` says who answered.
  - `answered_by`: the models the provider named in its answers. `unknown` is in the list when a call
    did not say, for example because its answer was cut off or it ended with a 5xx.
  - `provider_requests`: how many requests the provider got for these calls, the ones omp's
    auth-gateway repeated by itself included; `null` when a call did not say.
  - Both come from omp's auth-gateway, and only for Anthropic models, from the build with
    [jerryfane/oh-my-pi#61](https://github.com/jerryfane/oh-my-pi/pull/61) on. Otherwise they are
    `["unknown"]` and `null`. They are the gateway's word, not a signature by the provider.
  - An attempt during which the runner crashed has no `usage`: nothing is known.
- **Call cap:** `retry` counts omp runs, not model calls: omp retries a failing call by itself, up to
  about 13 times a minute (omp 19.8.7), until the stage's `timeout`. With `max_calls`, the run
  gateway forwards that many calls, retries included, and refuses the next one. The stage then
  fails with `over max_calls`.
  - Fetching the model list is not a call. The run gateway refuses omp's offer to send all its
    turns over one WebSocket, so that each turn is a request it can count.
  - It counts what stagehand forwards. The model service behind the gateway may try a forwarded
    call more than once.
  - It holds per attempt. `retry` and a waited-out usage limit each start a new attempt.
  - It needs the `sandboxd` executor; with `local` such a stage fails without running omp.
- **Attempt cap:** with `max_attempts: N`, the stage gets at most N attempts in one run. `retry`,
  a waited-out usage limit, `resume` and an attempt a crash interrupted all count. An attempt
  whose sandbox was refused, so that omp never started, does not.
  - When none is left, a usage limit fails the stage, short or long, in event runs too. The run
    then ends `failed`, not `skipped`. Slots that fall due before the limit ends are skipped as usual.
  - `resume` is refused, and changes nothing, if it would run the stage again. Stages after it can
    still be resumed.
  - `max_attempts: 1` with `max_calls: 1` lets one model call of the stage leave the runner in a
    run. A new run starts at zero; `max_runs_per_day` limits those.
- **Output limit:** with `max_output_tokens: N`, omp asks the model for at most N tokens per call, and
  the run gateway reads every call before it sends it. A call without `max_tokens`, with a higher one,
  or in a form it cannot read is not sent, and the stage fails with `over max_output_tokens`.
  - **The provider is asked for more than N.** The omp auth-gateway (19.8.7) adds an allowance for
    thinking to every call with thinking on: 4,096 tokens at effort `low`, 8,192 at `medium`, 16,384 at
    `high`, 32,768 at `xhigh` and `max`. Thinking and answer share the sum. On current Claude models
    `off` and `minimal` count as `low`.
  - An answer that is cut off fails the stage.
  - It holds per call; `max_calls` limits their number.
  - It needs an `anthropic/<model>` model: the ChatGPT subscription (`openai-codex`) takes no output
    limit. It also needs the `sandboxd` executor; with `local` such a stage fails without running omp.
- **Time limit:** `timeout` applies, and omp also gets `--max-time` set to 90% of the time left,
  so it can report before it is stopped.
- **Prompt:** the runner adds a short note to the prompt listing the input files and saying the
  answer must be JSON only.
- **What omp adds:** even with `tools: []`, omp puts text of its own in front of the prompt (measured
  with omp 19.8.7): about 11 KB of general instructions for a coding assistant, a short text with the
  system, the model and working rules, and one line with the date and the folder.
  - `system_prompt` replaces the first of these with your text, followed by a note of omp's about
    redacted content (270 bytes). The other two stay.
  - It is part of the registered pipeline. An input or an event cannot change it.

Where omp runs is a host setting, not part of the pipeline. Set it in the runner settings file
(`--config`, `$STAGEHAND_CONFIG`, or `<home>/config.yaml`):

```yaml
agent:
  executor: local            # development only: omp runs on this host, unsandboxed
  allow_unsafe_local: true   # required with local
  omp: /usr/local/bin/omp    # optional; default "omp" on PATH
```

The `local` executor is **not a sandbox**. omp's `read` tool can read any file the runner can
read, and it can fetch URLs. With no executor configured, an agent stage fails with "no agent
executor is configured on this runner".

### Production: sandboxd

In production, each attempt of an agent stage runs in a fresh
[sandboxd](https://github.com/gitmoot/sandboxd) Firecracker VM (strict profile, guest user
uid 1000), and the VM is destroyed afterwards.

- **What goes into the VM:** the stage's prompt and its `inputs`, each a regular file: the runner refuses a
  symlink, which could name any file it can read. A stage whose prompt carries the text of its inputs
  gets one omp settings file instead of the input files. The VM gets no environment variables and
  no credentials from the host.
- **Model calls:** the guest's omp sends them to `http://10.0.2.2:<host-port>`, the only host port
  a sandboxd instance exposes. There, stagehand runs a **run gateway** for the length of the
  attempt. It accepts only that attempt's random token, removes it, and forwards the call.
  The guest reaches anthropic models through `ANTHROPIC_BASE_URL`. For any other provider named in
  the stage's `model` (`openai-codex/gpt-6.3-astra`), stagehand also writes the guest omp's
  `models.yml` with that provider on omp's `pi-native` transport to the same gateway. Its
  `apiKey` names `ANTHROPIC_API_KEY`, which already holds the token, so the token is never
  written to the VM's disk. A role (`@smol`, or the legacy `pi/smol`) is left to omp. The
  provider must be in the omp auth-gateway's catalog and in the guest omp's model list.
- **No internet (`web: false`):** a VM normally reaches the internet, and a stage with `read` can
  open web addresses, also one that a text it reads tells it to open. With `web: false` stagehand
  asks sandboxd for a VM without internet, asks back what the VM has, and starts omp only when
  sandboxd confirms it. A sandboxd that cannot do this fails the stage before any model call. The
  model still sees everything the agent reads. The `local` executor refuses such a stage.
- **Run identity:** every call the run gateway forwards carries `X-Stagehand-Pipeline: <pipeline>`
  and `X-Stagehand-Run: <run id>`, taken from the attempt the token belongs to. Any `X-Stagehand-*`
  header the guest sent is dropped first, so a guest cannot claim another pipeline. `gateway-proxy`
  passes both through, so a proxy on either side of it can route or meter by pipeline, for example
  by sending one pipeline to a different provider key. The headers reach the provider unless such
  a proxy removes them. The `local` executor has no run gateway and sends no identity.
- **Reserve the gateway port** when it lies in the kernel's ephemeral range (Linux default
  32768-60999): the run gateway binds only while an agent stage runs, and in between any local
  client may be handed the port as its source port, which makes the next agent stage fail with
  `bind: address already in use`. Add it to `net.ipv4.ip_local_reserved_ports` (with the
  `gateway-proxy` port), for example in `/etc/sysctl.d/`. `serve` warns at start when it isn't.
- **Credentials:** the real model credential is added further along, by
  `stagehand gateway-proxy`, on the host that holds the omp auth-gateway token.
- **Where things run:** the runner (and so the shell stages) runs next to the data its shell
  stages need. The sandboxd instance can be on another host: one ssh tunnel forwards its API to
  the runner (`-L`) and its guest host port back to the runner's run gateway (`-R`).

```
guest omp ── token for this attempt ──▶ 10.0.2.2:43293 (sandbox host's -fc-host-port)
          ──▶ ssh -R ──▶ run gateway (stagehand serve on the runner host, 127.0.0.1:43293)
          ──▶ stagehand gateway-proxy (127.0.0.1:43295, adds bearer)
          ──▶ omp auth-gateway (127.0.0.1:4011) ──▶ provider
```

```yaml
agent:
  executor: sandboxd
  sandboxd:
    url: http://127.0.0.1:43292              # the instance's -listen (via the tunnel's -L)
    api_key_file: /etc/stagehand/sandboxd-api-key
    template: stagehand-omp-strict
    guest_omp: /usr/local/bin/omp            # default
    max_ttl: 1h                              # the instance's -max-ttl
    max_parallel: 1                          # agent stages at once; at most the instance's -max-vms
  model_gateway:
    listen: 127.0.0.1:43293                  # reached from the instance's -fc-host-port (tunnel -R)
    guest_url: http://10.0.2.2:43293
    upstream: http://127.0.0.1:43295         # stagehand gateway-proxy
```

- **Which models work:** the VM's omp gets only `ANTHROPIC_BASE_URL` and `ANTHROPIC_API_KEY`
  (the token for that attempt), so `anthropic/*` models work through this path.
- **How many at once:** up to `max_parallel` agent stages run at the same time (default 1),
  across all pipelines of the runner. Set it no higher than the instance's `-max-vms`: sandboxd
  refuses a VM beyond that as full, and the stage waits as a `deferred` attempt (see below; before
  sandboxd v0.6.3 it fails). Agent stages that become ready while every slot is taken wait as
  `pending` and start when one frees; their time limit starts only then.
  This limit is shared with `max_running`: three runs of a pipeline with `max_running: 3` run
  their agent stages three at a time only if `max_parallel` is at least 3, which in turn needs the
  sandboxd instance started with `-max-vms 3` or more (and a model gateway behind it that can take
  three sessions). With a lower `max_parallel`, the extra stages wait here for a slot.
- **One gateway, many attempts:** an instance has a single host port, and every VM of it reaches
  that port. The runner listens there while any agent stage runs, and gives each attempt its own
  random token. A call is forwarded only while its attempt runs, so one attempt cannot use
  another's model access, and a finished attempt's token stops working at once.
- **sandboxd refusing for now:** before a restart, sandboxd (v0.6.2 and later) drains: it refuses
  new VMs with HTTP 503 and `X-Sandboxd-Refusal: draining`, starting nothing, until its running
  VMs end. A host below its memory floor refuses the same way (`X-Sandboxd-Refusal:
  memory-floor`), and from v0.6.3 so do two more: a 503 with `worker-unavailable` (no compatible
  worker is online) and a 409 with `capacity` (every compatible worker is full). stagehand records
  such an attempt as `deferred`, not `failed`. The stage stays pending, takes no
  slot meanwhile, and tries again after sandboxd's `Retry-After` (30 s without one, kept between 5 s
  and 5 min). Deferred attempts never use the stage's `retry`, and the attempt's time limit starts
  again with each try. On a healthy instance each of these ends within one VM lifetime (a drain
  waits for the running VMs, and a full instance frees a slot as they end, none outliving
  `max_ttl`). So if sandboxd keeps refusing for longer than `max_ttl` plus 15 minutes, something
  needs an operator: the stage fails and parks the run, even with `on_fail: continue`, since the
  runner is at fault and not the stage.
  Only time spent trying counts: a retry that starts more than 5 minutes after its requested time
  (the runner was down, or no slot was free) starts the count again, and so does a resume. Any
  other refusal (`launch-failed`, `state-unavailable`, another value, or a 503 without one) is an
  ordinary failure, and so is a 409 without the capacity header (such as an owner conflict, which
  retrying cannot fix).
- **sandboxd not answering:** before it asks for a VM, stagehand checks that sandboxd answers at
  all. If not (its host is rebooting, or the tunnel to it is down), nothing was started, and the
  attempt is `deferred` like a refusal, with the same limit. A create that sandboxd was sent but
  never answered is still an ordinary failure: it may have started a VM.
- **sandboxd restarting mid-stage:** omp runs as a tagged command (the sandbox job id). If its
  output stream is cut without an end (sandboxd v0.7.0 and later restarting with its VMs kept),
  stagehand re-attaches with `process.Process/Connect` from the bytes it already received on each
  stream, so no output is lost or repeated, and the stage carries on in the same VM. It keeps trying
  for 5 minutes after each cut (half of the 10 minutes sandboxd keeps a finished command's output),
  then fails the attempt as before; a stage survives any number of restarts. A refused Connect (`not_found`,
  `out_of_range`, `aborted`) fails it at once. A sandbox image built before sandboxd v0.7.0 refuses
  a tagged command; stagehand then runs omp untagged, and a cut stream fails the attempt.
- **Crash recovery:** the sandbox job id is recorded before the VM is requested. Cleanup finds
  VMs by that id in the instance's inventory, so even a VM whose create response was lost gets
  destroyed.

Unit files and an example config are in [`deploy/`](deploy/).

## How a run works

- **Order:** a stage starts once every stage in its `needs` has succeeded (or failed with
  `on_fail: continue`). Stages that don't depend on each other run at the same time.
- **Shell stages:**
  - The command runs as `sh -c` in its own process group, with an **exact** environment.
  - A timeout or cancel kills the whole group.
  - The exit code decides the result.
  - To stop the run without failing it, a stage can write
    `{"decision":"blocked","summary":"…","needs":["…"]}` to `$STAGEHAND_RESULT`. The file takes
    only `decision` (`succeeded`, `blocked` or `failed`), `summary`, `needs` and `skip`; any other
    key fails the stage. It must be a regular file, not a symlink, of at most 1 MiB.
  - **Skipping later stages:** a succeeding stage can write `{"skip":["brief-2","look-3"]}` to say
    those stages are not needed.
    - A skipped stage still waits for its own `needs`. Once they succeed it is recorded
      `succeeded` with the summary `skipped: <stage> said it is not needed` and creates no new
      attempt, and the stages that need it run.
    - Skip does not spread: list every stage to skip.
    - Each name must be a stage that needs this one, directly or through other stages. Any other
      name (or an empty one) fails the attempt, which is retried like any failure, and nothing on
      the list is skipped. `skip` must be a list; with a `blocked` or `failed` decision it fails
      the stage, even when empty or `null`.
    - The stored list is checked again, the same way, every time the runner reads it back. If it
      no longer passes (a damaged database), the stage that wrote it fails, nothing on the list
      is skipped, and no stage after that stage starts, even one whose direct needs succeeded.
    - On resume, the decision stands while the stage that made it is not rerun. `--from` a skipped
      stage runs it, and keeps running it on later plain resumes until it succeeds. `--from` any
      stage upstream of it clears that override, and the stage is skipped again if the decision
      still stands. Only rerunning the stage that made the decision (`--from` it or a stage before
      it) produces a fresh decision.
- **What a shell stage sees:**
  - `PATH` from the runner (a standard system `PATH` if it has none), `HOME` and `TZ` from the
    runner only if it has them, and `LANG=C.UTF-8`;
  - `STAGEHAND_PIPELINE`, `STAGEHAND_RUN_ID`, `STAGEHAND_STAGE`, `STAGEHAND_ATTEMPT`;
  - `STAGEHAND_WORK`, the run's shared work directory, where stages pass files to each other;
  - `STAGEHAND_RESULT`;
  - `STAGEHAND_TRIGGER`, and for event runs `STAGEHAND_EVENT_ID`, `STAGEHAND_EVENT_FILE`, `STAGEHAND_EVENT_CONTENT_TYPE`;
  - the variables in its `env_keys`, and nothing else.
- **A failed or blocked stage parks the run.** Stages that depend on it are skipped. Stages that
  don't depend on it still finish. The run ends as `failed` or `blocked`.
- **`on_fail: continue`:** a stage with it that fails, once its `retry` attempts are spent
  (a timeout included), stays `failed` but does not park the run.
  - Only the stage's own failure counts. An attempt `interrupted` by a runner stop or crash, a
    stored skip list refused on read-back, or a backend that kept refusing to start the stage
    (sandboxd refusing for longer than any of its VMs can live) parks the run at that stage as it would without
    `on_fail`, and a resume reruns it.
  - The stages that need it run as if it had succeeded, without its output: an agent stage writes
    its `output` only when it succeeds, and a failed shell stage's files stay as it left them.
    An agent stage whose `inputs` name a missing file fails.
  - If every other stage succeeds, the run ends `succeeded`. `stagehand runs`, `stagehand show`
    and the status JSON list such stages as `failed_stages`. A succeeded event run's files are
    deleted as usual, logs included; the attempt's summary stays.
  - If something else parks the run, it is failed or blocked at that stage, never at this one.
  - A blocked result, a usage limit and a cancel act as they do without it.
- **Resume:** `stagehand resume <run> [--from <stage>]` reruns these stages, keeping the rest:
  - the given stage (by default, the one the run stopped on);
  - every stage that depends on it;
  - every stage that hasn't succeeded, except one the run continued past (`on_fail: continue`):
    the stages after it already ran without it.

  A resumed stage gets a fresh `retry` budget.
- **Usage limits:** when omp ends an agent stage on a provider usage limit that states how long
  to wait, the attempt is recorded as `limited`, not `failed`. stagehand only classifies the
  error omp finally reports; omp's own retry settings (`retry.maxDelayMs`, 5 minutes by default,
  its retry count, `retry.waitForUsageReset`) decide which waits it sits out itself and when it
  gives up and reports one. Only the provider's own form counts: an HTTP `429` whose
  JSON body is a `rate_limit_error`, followed by the `retry-after-ms` that omp appends from the
  response's retry headers. A 429 without a stated wait (omp may then guess a 30-minute backoff),
  an overload, or any other error stays an ordinary failure.
  - **Short limit** (the provider asked to wait at most `agent.usage_limit_wait`, default `2m`):
    the stage stays `pending` until the limit ends, holding no agent slot, then runs once more.
    That retry does not use the stage's `retry`, whatever `retry` says. A stage waits out one
    limit per run, or per resume; a second one is treated as long.
  - **Long limit:** the stage and the stages that depend on it are `skipped`, and the run ends
    `skipped` with halt reason `usage limit until <time>`; `run parked` is not logged. A skipped
    run is not resumable: the pipeline's next slot runs as usual. Scheduled slots that come due
    before the limit ends are recorded as `skipped` at once, without running any stage (shell
    stages included), for pipelines with an agent stage. `run` and events start runs as usual.
    This also holds when the run was cancelled, or was resumed and the limited stage did not run
    again, or its new attempt was deferred, cancelled or interrupted.
  - **Event runs** never end `skipped`: a long limit blocks the stage (`usage limit until <time>;
    resume after it`), so the run stays resumable, since the event is not delivered again.
  - `run --wait`, `resume --wait` and `trigger --wait` exit **75** (EX_TEMPFAIL) for a skipped
    run, instead of 1, and print `run #N skipped: usage limit until <time>; the next slot runs as
    usual`.
  - `status --json` shows `limited_until` on a pipeline while its limit lasts, and on its
    `last_run` when a limit skipped it or ended one of its stages and was not over when the run
    ended.
    `show <run-id> --json` shows it on the run and on the stage and attempt the limit stopped.
  - The wait is a runner setting: `agent: {usage_limit_wait: 5m}` in the settings file (a Go
    duration from `0` to `30m`; `0` means the default `2m`).
- **Spec snapshot:** each run keeps the spec it started with. Editing or replacing the pipeline
  never changes a run that is already in progress.
- **Runs at once:** by default a pipeline has at most one running run. Set `max_running: N` to
  let up to N runs of it run at the same time; queued events then start N at a time. Schedules
  keep coalescing: a schedule never starts a second scheduled run while one is running, so a
  schedule that comes due meanwhile fires once that run ends and a slot is free, and missed slots
  become a single run. Each run has its own work directory; stages of different runs share only
  the executor limits (see `max_parallel` above for agent stages). Shell stages of concurrent runs
  must not compete for the same files, ports or other machine-wide resources.
- **Runs per day:** with `max_runs_per_day: N`, at most N runs start per UTC day. Every start
  counts, however it was triggered and however the run ends, and so does every resume, because it
  runs stages again. A skipped run does not count. The count is kept in the database, so restarts,
  `add --replace` and removing the pipeline do not reset it; starts from before the key was set
  that day count too (not those of a stagehand version without this key). Once the day is full,
  `run` and `resume` are refused, queued events wait, and a schedule that comes due stays due; the
  next one starts at 00:00 UTC. A raised limit applies at once. `tick` does not wait for the next day, and `trigger --wait` exits **75** (EX_TEMPFAIL) and
  leaves its event queued. The ceiling belongs to the registered pipeline: after `remove`, resumes of
  its old runs still count but are not limited.
- **Crash recovery:** if stagehand stops or crashes during a stage, the next start marks that
  attempt `interrupted` and parks the run. It never retries the stage on its own, because a
  half-done stage may have side effects. A shell stage's command is held until its process group
  has been recorded, so a crash never leaves an untracked command running.
- **Cleanup:** every process group or sandbox an attempt starts is recorded as a pending cleanup
  before it starts, and the record is removed only once it is confirmed gone. Anything left over
  (after a crash, or a sandbox delete that failed) is retried at the next start and every minute
  while `serve` runs.
- **Stopping:** on `SIGTERM`, stagehand stops the running stages and starts nothing new. A run
  whose next stage was ready stays `running`, and the next runner continues it.

## Moving from `gitmoot pipeline`

Shell-stage specs carry over almost unchanged. The differences below are the ones that bite;
the first one fails **silently**.

| `gitmoot pipeline` | stagehand |
|---|---|
| The stage prints `{"gitmoot_result": {"decision": …}}` on stdout, and that decision decides the outcome | **stdout is only logged.** The exit code decides; to report `blocked` or `failed` while exiting 0, write `{"decision": "…", "summary": "…"}` to the file `$STAGEHAND_RESULT`. Unchanged scripts that print `blocked`/`failed` and exit 0 are recorded as **succeeded**, and the next stages run. |
| Decisions `approved`, `skipped`, `blocked`, `failed` | `succeeded` (or no file), `blocked`, `failed`. Any other value fails the stage. Use `succeeded` with a summary for "skipped". |
| `kind: shell` | Omit it: a stage with `cmd` is a shell stage. Unknown keys are rejected at `add`. |
| `interval: 1h`, `jitter: 10m` | `schedule: {interval: 1h, jitter: 10m}` |
| `repo`, `group` | Not used; put them in `description`. |
| The stage inherits the runner's environment | Exact environment: only `PATH`, `HOME`, `LANG`, `TZ` and `STAGEHAND_*`. Anything else (e.g. `GITMOOT_ORG_ROLE`, `HERDR_*`) must be listed in the stage's `env_keys`, with its value in `env:` (non-secret) or `env_file:` (secrets, mode 0600). The runner's own environment is never passed through. |
| `GITMOOT_PIPELINE_RUN_ID`, `GITMOOT_PIPELINE_STAGE_ID` | `STAGEHAND_RUN_ID`, `STAGEHAND_STAGE` |
| A timer runs `gitmoot pipeline run <name>` | Use a stagehand `schedule:`, or keep the timer and run `stagehand run <name> --wait`. It exits non-zero unless the run succeeds. |
| One pipeline per item, created with `pipeline add` then run | `stagehand add <spec> --replace --enable`, then `stagehand run <name> --wait --json`. |

Check a converted spec once in a scratch home (`stagehand --home /tmp/x add spec.yaml --enable &&
stagehand --home /tmp/x run <name> --wait`), including the path that reports `blocked`.

## Starting pipelines from events

A pipeline can also be started by something that happens outside stagehand, for example a mail
poller seeing a new message or a webhook receiver getting a call. Each accepted event queues one
run, and its payload becomes that run's input. Receivers live outside stagehand; they just call the
trigger.

```yaml
name: deck-review
events:
  max_queued: 20        # opt in; at most 20 events wait, more are refused
schedule: {interval: 24h}   # optional: schedule and events can share a pipeline
stages:
  - id: intake
    cmd: cp "$STAGEHAND_EVENT_FILE" "$STAGEHAND_WORK/mail.eml"
  - id: score
    needs: [intake]
    agent: omp
    inputs: [mail.eml]
    # …
```

**How events run**
- Runs start in arrival order, at most `max_running` at once (default 1). Agent stages still
  share the sandbox `max_parallel` at a time. With `max_runs_per_day` used up, events wait for the
  next UTC day, still counting against `max_queued`.
- When `max_queued` events are already waiting, a new trigger is refused and nothing is stored, so
  the caller knows to retry. Accepted events are never lost or run twice.
- A disabled pipeline refuses events; its queued events wait until it is enabled again.
- `remove` leaves queued events behind. `add` refuses that name until they are discarded with
  `drop-event`, so an old event cannot start under a new pipeline.
- **Schedule and events on one pipeline:** whichever has waited longer gets the next run, the due
  schedule or the oldest queued event. A schedule that is due again every time a run ends cannot
  starve events, and a stream of events cannot starve the schedule.

**What a stage sees.** Shell stages get the payload **only as a file**. stagehand never puts event content
into a shell command or an environment value. Shell stages get:

| Variable | Value |
|---|---|
| `STAGEHAND_TRIGGER` | `event`, `schedule` or `manual` |
| `STAGEHAND_EVENT_ID` | the event id (the caller's, or a generated one) |
| `STAGEHAND_EVENT_FILE` | path to the payload, exactly the bytes received |
| `STAGEHAND_EVENT_CONTENT_TYPE` | the sender's media type, if it was well formed |

Agent stages see the payload only if a shell stage copies it into `$STAGEHAND_WORK` and lists it in
`inputs`. A stage without `read` or `grep` then gets its text in the prompt.

**Idempotency.** Send an event id. The same id for the same pipeline always gives one event and one
run, so a webhook that retries cannot start duplicates. Without an id, every trigger is a new
event. Ids are 1–128 characters from `A-Z a-z 0-9 . _ : -`.

### HTTP trigger

`stagehand serve --trigger-addr 127.0.0.1:8798` serves `POST /v1/pipelines/{name}/events`.

- **Address:** loopback only, unless `--trigger-allow-remote` is also given. Put a TLS proxy in
  front of it before exposing it.
- **Body:** the raw payload.
- **Authentication:** every request must be signed with HMAC-SHA256, using the key in the host
  config's `events.secret_file` (a 0600 file):

```
X-Stagehand-Timestamp: <unix seconds, within 5 minutes of the runner's clock>
X-Stagehand-Event-Id:  <optional idempotency key>
X-Stagehand-Signature: sha256=<hex HMAC-SHA256(key, timestamp "\n" pipeline "\n" event_id "\n" body)>
```

```sh
KEY=$(cat /etc/stagehand/trigger.key); TS=$(date +%s); ID=msg-123
SIG=$( { printf '%s\n%s\n%s\n' "$TS" deck-review "$ID"; cat mail.eml; } | openssl dgst -sha256 -hmac "$KEY" -r | cut -d' ' -f1)
curl -sS -X POST http://127.0.0.1:8798/v1/pipelines/deck-review/events \
  -H "X-Stagehand-Timestamp: $TS" -H "X-Stagehand-Event-Id: $ID" -H "X-Stagehand-Signature: sha256=$SIG" \
  -H 'Content-Type: message/rfc822' --data-binary @mail.eml
```

| Status | Meaning |
|---|---|
| 202 | Accepted and queued (JSON gives the event id, size and SHA-256) |
| 200 | Duplicate: this event id was already received; the original event and its run are returned |
| 401 | Missing, stale or wrong signature |
| 404 | No such pipeline, or it has no `events:` block |
| 409 | Pipeline disabled, or removed while the event came in; nothing was stored |
| 413 | Payload larger than `events.max_payload_bytes` (default 64 MiB) |
| 429 | Queue full (`Retry-After: 60`); nothing was stored |

### CLI trigger

```sh
stagehand trigger deck-review --event-id msg-123 --payload-file mail.eml [--content-type message/rfc822] [--wait] [--json]
```

- Reads the payload from stdin if `--payload-file` is not given.
- Needs no signature: whoever can run it can already read the home.
- `--wait` waits for the event's run and exits non-zero unless it succeeded. If no `serve` is
  running, it runs its own pipeline's queued events itself (in order, up to and including this
  one) and returns once those runs have ended. Newer events and other runs are left for `serve`
  or a later command; if the pipeline is at `max_running`, it runs only the oldest running run
  until a slot frees.

Related commands:

| Command | What it does |
|---|---|
| `events [--pipeline N] [--state queued]` | Lists accepted events |
| `drop-event <id>` | Discards a queued event and its payload |
| `status --json` | Shows `queued_events` for each pipeline |
| `show <run-id>` | Shows the run's event: id, source, size, SHA-256; never the payload |

### Payload retention

Payloads can be confidential (for example, mail with attachments).

- **What is kept:** an event's payload, and the files of its run (work, logs, results), while the
  event is queued and while its run is running or parked, so a parked run can be resumed.
- **When it is deleted:** as soon as the run **succeeds**. The run's database record stays: states,
  exit codes, cost and summaries.
- **Purging a parked run:** `stagehand purge <run-id>` deletes a parked event run's files and payload
  once it will not be resumed; after that it cannot be resumed.
- **Crash safety:** a deletion is recorded in the database before any file is removed, so it can
  never race a resume. A deletion interrupted by a crash is finished by the next clean-up sweep,
  at start-up and every minute. Payload files no event refers to are removed by the same sweep.
  An intake holds a lock on its file until its event is committed, and the sweep never removes a
  file it cannot lock, so an intake in progress is never touched, however long its sender took.

### Host settings

```yaml
# runner config
events:
  secret_file: /etc/stagehand/trigger.key   # required for --trigger-addr; 0600
  max_payload_bytes: 67108864               # default 64 MiB
```

## Commands

```
stagehand [--home DIR] [--config FILE] <command>

add <spec.yaml> [--replace] [--enable]   register (or update) a pipeline
list [--json]                            pipelines with schedule and last run
show <name|run-id> [--json]              a pipeline, or one run with its stages
enable <name> | disable <name>           turn the schedule on or off
remove <name>                            delete a pipeline (its runs stay)
run <name> [--wait|--queue] [--json]     start a run
runs <name> [--limit N] [--json]         newest runs of a pipeline
resume <run-id> [--from STAGE] [--wait|--queue] [--json]   re-run a parked run from a stage
cancel <run-id>                          stop a running run
serve [--status-addr ADDR] [--trigger-addr ADDR]   run schedules, events and stages until stopped
tick                                     one pass: fire due schedules and queued events, run them to the end
status [--json]                          last and next run per pipeline
trigger <name> [--event-id ID] [--payload-file F] [--wait]   queue an event run
events [--pipeline N] [--state S] [--json]                   accepted events
drop-event <event-id>                    discard a queued event and its payload
purge <run-id>                           delete a finished event run's files and payload
version
```

- **Home directory:** the database, logs and work files live in the home. It is `--home`, else
  `$STAGEHAND_HOME`, else `/var/lib/stagehand` for root, else `$XDG_STATE_HOME/stagehand`.
- **One executor per home:** only one process runs stages for a home at a time, enforced by a
  lock on `stagehand.lock`. While held, the lock file names its holder (`serve` or a one-off
  command). Who runs a `run` or `resume`:
  - **`--queue`:** never runs anything here and never touches the lock: the run is recorded and
    the command returns at once, exit 0, so a caller with a short timeout cannot be held by a
    long run. A running `serve`, or the next `serve` or `tick`, starts it (whether serve runs is
    the service manager's answer, e.g. `systemctl is-active stagehand`). With `--json` it prints
    `{"id": N, "pipeline": "…", "state": "queued"}`. `--queue` and `--wait` exclude each other.
  - **`serve` holds the lock:** `run` and `resume` record the run and `serve` carries it out.
    Without `--wait` they return at once, exit 0 (`--json`: the same object). With `--wait` they
    wait for the result, and take over if `serve` goes away. `cancel` records the request and
    `serve` stops the run.
  - **Another one-off command holds it:** `run` and `resume` wait for the lock, then run their
    own stages. They are never left queued with nobody to run them.
  - **Nobody holds it:** the command runs the stages itself and returns when the run ends.
  - **`serve` starts while a one-off command holds it:** `serve` waits, already answering on
    `--status-addr` and `--trigger-addr`, and no other command takes the lock before it. The
    holder lets its running stages finish and starts no more; `serve` continues its runs, and
    the command still waits for the result. A second `serve` for the same home is refused. A
    `serve` that must first upgrade the database exits instead of waiting (see
    [Upgrading and rolling back](#upgrading-and-rolling-back)).
- **Exit status:** whenever `run` or `resume` reports a finished run (it ran here, it waited,
  or another process settled it first), it prints the run and exits non-zero unless the run
  succeeded: 75 when a usage limit skipped it, 130 when interrupted, 1 otherwise. A queued
  run (above) exits 0.

### Status for dashboards

`stagehand status --json`, or `GET /status` on a `serve --status-addr` listener, returns:

```json
{
  "generated_at": "2026-11-03T10:00:00Z",
  "version": "v0.1.0",
  "pipelines": [
    {
      "name": "nightly-export",
      "enabled": true,
      "schedule": {"interval": "24h", "jitter": "10m"},
      "next_due_at": "2026-11-04T03:04:12Z",
      "active_run_id": null,
      "active_run_ids": [],
      "max_running": 1,
      "runs_today": 1,
      "queued_events": 0,
      "last_run": {
        "id": 12, "trigger": "schedule", "state": "succeeded",
        "created_at": "2026-11-03T03:02:00Z", "finished_at": "2026-11-03T03:09:41Z",
        "cost": 0, "input_tokens": 0, "output_tokens": 0
      },
      "spec_hash": "…"
    }
  ]
}
```

A succeeded run that went on past failed stages (`on_fail: continue`) lists them, in spec order,
as `"failed_stages": ["animate_2"]`; the key is absent otherwise.

`active_run_ids` lists every running run of the pipeline, oldest first, and `max_running` is how
many may run at once. `active_run_id` is the first of `active_run_ids` (or `null`), kept for
readers written before a pipeline could have several. The plain `stagehand status` table shows the
same as `RUNNING`, for example `2/3`.

`runs_today` is how many runs and resumes started this UTC day. `max_runs_per_day` is next to it
when the pipeline has one.

The status listener accepts only loopback addresses. Put an authenticating proxy in front of it
if anything off the host should read it.

## Running as a service

```ini
# /etc/systemd/system/stagehand.service
[Unit]
Description=stagehand pipeline runner
After=network-online.target
Wants=network-online.target

[Service]
Environment=HOME=/root
ExecStart=/usr/local/bin/stagehand --home /var/lib/stagehand serve --status-addr 127.0.0.1:8795
Restart=on-failure
RestartSec=10
KillMode=control-group
TimeoutStopSec=60

[Install]
WantedBy=multi-user.target
```

- **Stopping:** on `SIGTERM`, `serve` stops the running stages and parks their runs as
  `interrupted`, so they can be resumed later.
- **Crashes:** `KillMode=control-group` makes systemd kill any stage processes left behind if the
  runner crashes.
- **`HOME`:** systemd sets no `HOME` for a root service without `User=`, and stages get the
  runner's `HOME` (or none). Set it, as above, if stages run tools that keep credentials there
  (omp, herdr, gh); otherwise they work under `stagehand run` but fail under `serve`.

### Upgrading and rolling back

1. Check that nothing is running: `stagehand status --json` shows `active_run_id: null` for every
   pipeline (and, from the version that added it, `active_run_ids: []`).
2. `systemctl stop stagehand`, then copy `$STAGEHAND_HOME/stagehand.db` somewhere safe. This copy is
   the rollback.
3. Put the new binary next to the old one, then `mv` it over `/usr/local/bin/stagehand`. Renaming
   on the same filesystem is atomic and avoids "text file busy".
4. `systemctl start stagehand`, then check `stagehand version` and `GET /status`.
   - The service upgrades the database when it starts. No command of a newer binary, `serve`
     included, upgrades it while another process runs stages on that home: it exits and changes
     nothing. If a one-off command is still running, systemd starts the service again until it ends.
   - A newer version can refuse a stored spec that an older one accepted. That pipeline has an
     `error` in the status and a warning in the log, and does not run until it is added again.

To roll back, do the same with the previous binary. The database only gets new migrations: an older
binary refuses a newer schema rather than misreading it (`database schema version N is newer than
this binary supports`). Rolling back across a schema change therefore needs the database file
backed up before the upgrade. Restoring that backup is the supported rollback: an older binary also
rejects specs and run snapshots that use a key it does not know (such as `max_running`), so a
schema-only downgrade is not enough once a pipeline uses a new key.

The sandbox tunnel (`deploy/stagehand-hetzner2-tunnel.service`) reconnects on its own after a
network drop. Before each connection, `stagehand tunnel-clear-stale` ends a session on the far side
that still holds the forwarded port, but only one it can prove is this host's own dead
connection. That means an sshd-session on exactly that address and port, whose client is this host
and whose TCP connection no longer exists here. Live sessions and other hosts' sessions are left
alone.

## Development

```sh
go vet ./...
go test -race ./...
```

## License

Apache-2.0
