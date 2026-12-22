# Plans index

Every planning document in this repository, oldest first.

The client is usually the small end of a change that is mostly
somewhere else, so most of what lands here is planned in another
repository. A plan appears below when this repository holds the plan
file, whether or not the plan of record is ours.

Status cells use the shared vocabulary the `plan-index` consistency
audit enforces across the fleet: `Proposed`, `Not started`,
`In progress`, `Blocked`, `Complete`, `Abandoned` or `Superseded`. A
status says whether the plan still wants attention and nothing else --
what happened lives in the plan file.

A plan linked by a pinned `blob/<sha>/` URL has been retired, and its
row is marked `(retired)`. Its reasoning now lives in the `docs/` page
that owns the topic; the pinned copy is frozen history rather than a
maintained document, so it may state things a later phase overturned.

| Date | Plan | Intent | Status |
|------|------|--------|--------|
| 2026-07-20 | [VDI console tokens phase 4](https://github.com/shakenfist/client-python/blob/f00972777b379a811ecdf9e13a1aea30e77b5392/docs/plans/PLAN-vdi-console-tokens.md) (retired) | The client-python side of a cross-repository plan whose plan of record is shakenfist's `PLAN-kerbside-vdi-tokens.md`: three apiclient methods for the token-minting endpoints, and a `sf-client instance vdiconsole` that lands the user in a session over the Kerbside proxy when the server advertises one | Complete |
| 2026-08-30 | [Agent operation deadlines phase 6](https://github.com/shakenfist/client-python/blob/635c393ecc7d3a6905abd252710c1584ec1084b4/docs/plans/PLAN-agent-operation-deadlines-phase-06-client.md) (retired) | The client-python side of a cross-repository plan whose plan of record is shakenfist's `PLAN-agent-operation-deadlines.md`: deadlines and progress timeouts propagated from each await helper's own budget, `--deadline` and `--progress-timeout` on the three agent CLI verbs, and await loops that fail fast on a terminal operation state instead of polling to their timeout (client-python#363). The `agentoperation-deadlines` capability this gates on is shakenfist#4005, merged; until a cluster runs a server with it, the propagation here is inert by design | Complete |
| 2026-10-20 | [Scheduler reservations phase 7b](PLAN-scheduler-reservations-phase-07b-client-views.md) | The client-python side of shakenfist's `PLAN-scheduler-reservations.md`: `sf-client node capacity` over `/admin/resources`, which had a client verb and no command, with committed and measured kept apart and hypervisors the scheduler left out listed instead of dropped; a fix for `node resources`, which crashes on any real event; and commands for phase 7's namespace and claim events. It also carries the readers of the server's phase 7a: the cluster claims ledger and the exclusion reasons in `node capacity`, and `namespace claim list --all` and `--coverage` | Complete |
| 2026-11-18 | [Agent operation dependencies phase 3](PLAN-agent-operation-dependencies-phase-03-client.md) | The client-python side of shakenfist's `PLAN-agent-operation-dependencies.md`: `abort` into `TERMINAL_AGENT_OPERATION_STATES` in its own commit and before anything else can create an operation which reaches it, `depends_on` and `runs_after` on the three creating helpers behind the `agentoperation-dependencies` capability, an edge constructor, and a chain await which walks `dependency_failure` back to the operation that actually failed. The capability gate here raises rather than silently sending nothing, unlike the deadlines gate, because a dropped ordering edge means "run now" where an omitted deadline only means "server default"; and a creating call checks the edges it sent came back, because an older `sf-database` drops them and answers 200. The phase also lands a second pull request in shakenfist, which this row does not number, carrying the first functional test of a real dependency chain and the suite's own missing `abort` | In progress |
| 2026-11-19 | [OIDC authentication phase 7](PLAN-oidc-authentication-phase-07-client-flows.md) | The interactive half of human login, whose plan of record is shakenfist's `PLAN-oidc-authentication.md`: the device authorization flow and the authorization code flow with PKCE, `sf-client login` and `logout`, and the first credential this client has ever written to disk. The server half is finished and advertises `human-login-metadata` and `human-login`, so nothing here needs a server change. Two survey findings shaped it: the plan of record said the client would present the right namespace key for each request, which nothing in a request can decide, so the set is resolved by an explicit current-namespace selection instead; and the cache path the plan proposed, `~/.shakenfist/oidc-cache`, cannot exist, because `~/.shakenfist` is the configuration file every user already has | In progress |
