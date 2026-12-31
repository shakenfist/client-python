# Why the code is the way it is

This page is for somebody about to change the client, by hand or with
an agent. It holds the invariants which read as tidy-up targets and are
not: a filter that looks redundant, two columns that look like they
should be one, a test that looks like it asserts the obvious. Each one
has been simplified away at least once in review or in a draft, so each
says what breaks when it goes.

It is not a usage guide. What the commands do, and what an operator
should expect from them, is in the pages beside this one, which each
section names. `AGENTS.md` carries the conventions and points here.

## VDI Console Access

What the commands do, and which combinations of path and viewer write
the console token to disk, is in [vdi-console.md](vdi-console.md).
These things about the code are not derivable from reading it:

- `get_vdi_console_proxy_file` in `shakenfist_client/apiclient.py`
  fetches the `.vv` body with a plain `requests.get()` and must NOT
  attach an SF bearer token. The capability is already embedded as a
  JWT in the URL, and sending the bearer token as well would put a
  long-lived credential where a single-use one belongs.
- `get_vdi_token_public_keys` (`GET /admin/vditokenpubkey`) has no CLI
  caller. It exists for Kerbside's source driver, so "unused" is not a
  reason to remove it.
- Every viewer launch passes an argument list to `subprocess.run()`,
  and nothing in the client builds a shell command line. The launch
  used to be one, and a proxy URL carrying a JWT is the worst thing to
  hand a shell: what the token contains then decides where the argument
  ends. A new viewer, or a new flag for an existing one, is another
  element in the list.
- A proxy console URL is a credential, and rendering it anywhere is
  how that credential escapes. Two mechanisms cover the known routes,
  and they are not interchangeable. `apiclient.redact_tokens()` is
  applied where `get_vdi_console_proxy_file()` raises, because requests
  builds its exception messages out of the URL and an uncaught one is
  printed as a traceback that no logging filter ever sees. `main.py`
  installs the same function as a logging filter, which covers what
  libraries log -- `_request_url()`'s response bodies, urllib3's
  request targets. A new way to render that URL needs one of the two
  applied to it; neither is automatic.

The launch logic and viewer-selection chain live in
`shakenfist_client/commandline/instance.py`.

## Namespace Capacity Claims

What the commands do, the two claim states and what each refusal
status means is in [namespace-claims.md](namespace-claims.md). These
invariants in the code look like tidy-up targets and are not:

- `update_namespace_claim()` filters `None` arguments out of the body
  on purpose. The server reads the body as a field mask, so sending
  every dimension -- read back from the claim or otherwise -- turns a
  re-date into a resize and races concurrent writers. Do not "simplify"
  the filtering away.
- `expires_in_seconds` is a duration rather than a timestamp, because
  the expiry is computed from the cluster's clock -- the only clock the
  expiry sweep compares against. Converting a local datetime here would
  fold workstation clock skew into the expiry.
- The CLI keeps `state` and `coverage_state` as separate columns. They
  answer different questions, and an expired claim (`created` /
  `expired`) is the one an operator has to act on, so collapsing them
  into a single status hides it.
- 503 is `ServiceUnavailableException`, separately from the other
  refusals, because the claims API has two retryable ones -- capacity
  accounting not built yet, and a claim contended past the optimistic
  retry budget -- and a caller has to be able to tell them from a
  durable refusal. `main.py`'s `GroupCatchExceptions` reports it as a
  retry. The client does not retry a 503 itself.
- Each hold verb (`get_namespace_claim_holds()`,
  `book_namespace_claim_holds()`, `release_namespace_claim_hold()`) probes
  the `claim-shape-holds` capability before sending anything. Against a
  server without it the sub-resource does not exist, and the probe is what
  turns that into a refusal the caller can read. Do not drop it as a
  redundant round trip.
- `create_instance()` checks that capability on exactly the condition it
  builds the `hold` body key on: `if hold`. That is what stops a named hold
  reaching a server which would quietly place the instance anywhere
  instead, and it is why an ordinary create neither probes nor changes
  behaviour. A check on a wider condition costs every create a round trip;
  on a narrower one, it lets a named hold through unchecked.
- A hold shape is built with `util.parse_shape()` and carries no
  `affinity` key, while a placement query's shape may. The two vocabularies
  differ by that one key on purpose: a hold is booked on a node rather
  than against a rule, and the server refuses a document there. Do not
  merge the two shape builders to "share" the key.

## Placement Query

What `sf-client placement check` does and how to read its answer is in
[placement-query.md](placement-query.md). These invariants look like
tidy-up targets and are not:

- `check_placement()` returns a set that does not fit rather than raising,
  and the command exits zero for it. The server answers `fits: false` with
  a 200 precisely so "the cluster is full" can be told from "the query
  failed"; raising would discard the distinction the endpoint exists to
  draw.
- `--affinity` pairs with `--shape` by position, and a differing count is
  refused. Padding the shorter list would attach a document to the wrong
  shape or drop one silently.
- The per-shape node and candidate list is rendered only when it arrived.
  The server sends it to a cluster administrator alone, so indexing it
  unconditionally fails for everyone else.

## Node Capacity View

What `sf-client node capacity` prints and how to read it is in
[cluster-capacity.md](cluster-capacity.md). These invariants look like
tidy-up targets and are not:

- The binding marker (`_capacity_binding_cpu()` in
  `commandline/node.py`) is a copy of the server's arithmetic in
  `shakenfist/scheduler.py` (`_has_sufficient_cpu()`): the charge is
  `max(measured, committed)`, and the ceiling is the row's limit, or hard
  max only for a node with no row. A change there must be made here too.
  A payload missing an input marks nothing.
- Committed, measured, limit and hard max stay separate columns. Merging
  them into "used" hides which ledger is binding.
- A hypervisor absent from the server's `per_node` is listed under the
  tables, never dropped, because the busiest node is the one most likely
  to be missing.
- `n/a` (key absent: an older server) and `-` (key sent as `None`) are
  deliberately different, via `util.render_optional()`. Do not render
  either as zero.
- A degraded displaced-holds read is rendered as unknown, never as zero.
  The server sends a count of zero with a degraded flag when it could not
  read them, so printing the count alone says "none" about a question
  nobody managed to ask. This is the same kind of thing as `n/a` versus
  `-`, and for the same reason.
- `CAPACITY_SIMPLE_KEYS` is append-only, and so is deliberately not in the
  order the server publishes its keys: the held figures sit last although
  the server publishes `cpu_held` mid-sequence. Scripts read simple output
  by column, so a key inserted to match the server moves every column after
  it. Do not re-sort the tuple.

## Agent Operation Deadlines

`deadline_seconds` and `progress_timeout_seconds` bound an in-guest
agent operation on the *server*. These invariants read as tidy-up
targets and are not:

- `TERMINAL_AGENT_OPERATION_STATES` hand-duplicates
  `AgentOperation.TERMINAL_STATES` in the server repository
  (`shakenfist/operations/agentoperation.py`). The client cannot import
  it, so a state added there has to be added here too.
- Nothing derives a deadline from the async strategy. The strategy says
  how long this client will block; the deadline says how long the
  operation may live. Deriving one from the other gave every CLI
  invocation a 60 second server side kill, because `pause` is the CLI
  default.
- The timing values are tested with `is not None`, never truthiness. The
  server reads `0` as "no such budget at all", which is a different
  answer from omitting the key, and `--deadline 0` has to reach the wire.
- `_add_agentop_timing()` is called by the three creating helpers rather
  than by `_await_agentop()`, because by the time that is polling the
  POST which created the operation has already gone out.
- `await_agent_command()` and `await_agent_fetch()` floor the deadline
  they derive at one second rather than sending the `0` an exhausted
  budget would otherwise produce. The server reads `0` as "no such
  budget at all", so an operation nobody is left waiting for would run
  on under the server's own default instead of being reaped.
- `await_agent_fetch()` carries a caller's `progress_timeout_seconds`
  through to the server and `await_agent_command()` has no such
  parameter. That asymmetry is the server's: `agent/get` is progress
  capable and `agent/execute` is not, so the server stores `0.0` for an
  execute operation's progress timeout and `instance_execute()` raises
  `TypeError` rather than accept one.
- `AgentAwaitTimeout` and `AgentOperationFailed` are two classes, and
  neither derives from the other. The first means the budget ran out with
  the operation still in flight; the second means the server reported a
  definitive failure. Collapsing them, or making one a subclass of the
  other so a caller can catch both, puts back the complaint the split was
  made to answer: a failure the server has already decided is reported as
  a wait that has not finished yet. A caller which genuinely wants either
  catches both by name.
- `_await_agentop()` is the only place which polls an agent operation's
  state. `await_agent_command()` and `await_agent_fetch()` hand it their
  own remaining budget and then catch `AgentOperationFailed` to enrich it
  with console data; they do not re-poll. A loop below that call would be
  an already expired copy of the one inside it.
- Collecting a completed operation's answer -- waiting for its results to
  be written, and for a blob holding them to reach `created` -- runs on
  `AGENTOP_RESULT_COLLECTION_TIMEOUT` and not on what is left of the
  caller's `timeout`. The caller's budget bounds the guest doing the
  work; once the operation is complete the guest has finished and what
  remains is the cluster writing the answer down, so an operation which
  completed with a tenth of a second to spare must not be reported as
  one which produced nothing. Both waits raise `AgentAwaitTimeout`
  rather than returning, including the blob wait, which used to read the
  blob whether or not it had been created.

The capability gate (`agentoperation-deadlines`) fails closed: against a
server which does not advertise it the client sends nothing. The CLI
warns only when the user typed a flag, because an omitted flag already
means "the server default". `AgentOperationFailed` is in
`GroupCatchExceptions`, because once the server side deadlines deploy an
`expired` operation is a routine CLI outcome rather than a bug.

There is deliberately no user-facing page for the timing model. The
server and client halves of it are to be written up once, together,
in the server repository, so until that is written the `--help` text
on `instance execute`, `upload` and `download` is what a user has, and
a page here would be the second place the story is told.

## Artifact Uploads

`upload_artifact()` and `blob_artifact()` send `artifact_type` only to a
server which advertises the `artifact-upload-types` capability, and
`_artifact_type_body()` is the one place that decides it. The gate looks
like belt and braces over a field an older server would ignore, and it
is not:

- A request body **merges into the handler's keyword arguments** on the
  server side (`external_api/base.py`'s `log_request`), so a key the
  server does not declare is a `TypeError` in the handler -- a 500,
  not an ignored field. The capability and the endpoint's
  `artifact_type` parameter arrived in the same server commit, so the
  capability is exactly the test for "this server will understand the
  field".
- Asking for a type other than `image` against such a server **raises**
  rather than quietly uploading an image. The silent downgrade is the
  bug this replaced: the parameter was accepted, capability checked,
  and then left out of the request, so every caller that asked for
  `other` got an image and nothing said so (issue #430).
- Both upload helpers in `util.py` carry `artifact_type` through,
  because they are the only callers of `upload_artifact()` in this
  package. Without it the parameter is unreachable from anything but a
  direct `apiclient` call, which is how it came to be dead.
- The refusal is checked **twice, deliberately**.
  `verify_artifact_type()` is called at the top of
  `upload_artifact_with_progress_file_like_object()`, before the first
  chunk, and `_artifact_type_body()` checks it again when it builds the
  body -- which happens on that function's last line, after the whole
  file has crossed the network. Only the early call is any use to a
  person: a refusal after the transfer leaves them with an orphaned
  upload and nothing they could have done differently. The late one is
  the backstop for a direct `apiclient` caller which never passed
  through the helper. `instance upload` hoists
  `_warn_if_timing_unsupported()` for the same reason, and pins the
  ordering with a test, as this does.

## The Mode on instance upload

`sf-client instance upload` sends the uploaded file's permissions to
the server as the `mode` of the agent operation's `chmod` command. The
spelling it sends looks wrong twice over and is not:

- It is a **string**, not the `os.stat()` integer the command used to
  pass. The server declares `mode` as a string, so with schema
  enforcement on, an integer is refused before the handler runs:
  `Malformed Request: mode: Not a valid string` (issue #428), and the
  file never reaches the guest although the blob uploaded.
- It is **decimal**, not the octal `644` a human would write for a
  mode. Both readers of a numeric mode use `int()`, base ten: the API
  handler validates with `int(mode)`, and the sidechannel's
  `ChmodCommand` converts with `int(cmd['mode'])` before handing the
  result to `symbolicmode.chmod()`, which applies an integer as the raw
  mode value. So `'644'` means decimal 644, which is `0o1204`: the
  sticky bit, and permissions nobody asked for. The issue's own
  suggested fix had this bug. `symbolicmode` parses a *digit string* as
  octal and an *int* as a raw mode, and only the int path is reachable
  from here.
- `stat.S_IMODE()` is applied, so the file type bits `st_mode` carries
  do not travel. They were only ever harmless because `chmod()` ignores
  them.

A symbolic mode (`u=rw,g=r,o=r`) is the other spelling the server
accepts, and it is read by the fallback branch in both places. It is
not used here because it cannot express the setuid, setgid and sticky
bits that a numeric mode carries exactly.

## Boolean Values in Long Form Specs

`util.spec_boolean()` reads the boolean in a `key=value` spec -- today
only a netspec's `float=`, read by `_parse_detailed_netspec()` in
`commandline/instance.py`. It is where the next such key reads its
value, and the three things about it which look wrong are each
deliberate:

- **The accepted spellings are written out rather than imported.** They
  are marshmallow's `fields.Boolean.truthy` and `.falsy` sets, which is
  what the server reads a declared boolean with
  (`validation.declared_boolean()`). marshmallow is not a dependency of
  this client, and taking one on to read two frozensets would be a
  larger change than the drift it would prevent. What keeps the copy
  honest is that the server pins its own with a test, and that an
  unknown spelling here is refused rather than guessed at.
- **An unknown spelling returns `None`, and the caller refuses it.** It
  is not passed through for the server to judge, which is what this
  client does with a malformed videospec `memory`, because the server
  does *not* judge it: a value outside the declared sets reaches
  `bool()`, where every non-empty string is true. Forwarding `float=noo`
  would hand the caller a floating IP they did not ask for, so a typo
  has to stop at the CLI with a `click.BadParameter`. The same reasoning
  does not apply to a non-numeric `memory`, which the server's schema
  refuses with a 400.
- **Mixed case is refused.** `tRuE` is in neither set. The case
  sensitivity is marshmallow's -- the word forms are accepted in lower
  case, Capitalised and UPPER CASE and nothing else -- and folding the
  case here would accept spellings the cluster does not, which is the
  bug this replaced in a new direction. `float=yes` meaning false for
  years (issue #401) came from this client deciding for itself what a
  boolean looks like.

The spellings a user sees come from `util.API_BOOLEAN_HELP`, which the
`-N` help on `instance create` and `instance add-interface` is built
from, so the set is written once.

A malformed comma-separated networkspec element (not exactly one `=`)
raises `click.BadParameter` too, so both `instance create` and
`instance add-interface` exit 2 without sending a partial or null
network description to the API.

## Refusals Exit Non-Zero

A refusal raises -- `click.BadParameter` where one input is wrong,
`click.UsageError` where a combination is -- rather than printing and
returning. `instance create` and `instance set-metadata` follow this;
the exceptions are listed at the end of this section. The two forms look alike in a terminal and are
not alike to a script: a bare `return` from a command function exits 0,
so `instance create` reported success for an instance it had not
created. Nine refusals did that until issue #505, which is also why a
test asserting only the message is not enough. Assert the exit code, or
the next one goes unnoticed the same way.

The three long form specs -- network, disk and video -- are read by one
function, `_parse_keyvalue_elements()`. Three copies of "split on comma,
then on equals" is what let them drift: the network one was converted to
a refusal with exit 2 and the other two were left printing, so a single
command refused `-N` with exit 2 and `-D` with exit 0.

`_convert_metadata()` raises its own `click.BadParameter` rather than
printing the JSON parser's complaint and re-raising. Printing and
re-raising is what put the silence there: both callers caught the
exception and returned, because the message had already been printed, so
neither had any reason to produce an exit code.

An empty element is named rather than quoted. `-N network_uuid=n,` leaves
an empty string after the trailing comma, and quoting it gives a message
which ends in a colon and nothing at all.

Not converted, deliberately: the `--confirm` guards on
`instance delete-all`, `namespace clean` and `network delete-all`. Those
print "You must be sure" and return, which is defensible -- nothing was
asked for and nothing was done -- though whether they should exit
non-zero has not really been argued either way.

Also not converted, and not defensible: `instance add-interface` prints
and calls `sys.exit(1)` for a missing or doubled interface choice (exit 1
rather than 2, and not a raise), and `blob show` prints 'No blob found'
and exits 0 where `instance show` exits 1. They are outside the issue
#505 refusals and wait for their own change.

## Agent Operation Dependencies

`depends_on` and `runs_after` order in-guest agent operations on the
*server*, and they are not interchangeable: a failed `depends_on`
dependency cascades its dependent to `abort`, whereas a `runs_after`
dependency only sequences it and the dependent runs regardless.

There is deliberately no usage guide for either edge kind here. The
server repository will describe both once, in
`docs/developer_guide/agent_operations.md`, which does not exist yet;
until it does, the docstrings on `agent_dependency()`,
`await_agent_chain()` and the three creating helpers are what a caller
has. This section holds only the invariants which read as tidy-up
targets and are not:

- `TERMINAL_AGENT_OPERATION_STATES` has five members, and `abort` had
  to arrive before the submission parameters rather than after. Until a
  caller can declare a dependency no operation it created can reach
  `abort`, and a client which could create one before it recognised the
  state would poll to its deadline and hand back an aborted operation
  with no exception. `await_agent_command()` would then raise
  `AgentAwaitTimeout` about an operation whose timeout was never the
  problem.
- The capability gate for dependencies *raises* where the deadlines gate
  silently sends nothing, and the two helpers sit beside each other so
  the divergence is visible. Silence means different things: an omitted
  deadline means "the server's own default applies", whereas a dropped
  ordering edge means "run now", the precise outcome the caller declared
  the edge to prevent.
- Neither `None` nor an empty list is a declaration, so neither consults
  the capability nor sends a key. The timing parameters test
  `is not None` because zero is a real budget there; it is not here.
- The client validates an edge's shape and deliberately carries neither
  of the server's bounds, the edge-count limit or the `settle_seconds`
  ceiling. Both are deployment policy read from the cluster's own
  configuration, and the ceiling has already moved by two orders of
  magnitude in one release.
- `_verify_agentop_dependencies()` exists because an older `sf-database`
  behind a new `sf-api` accepts the edges, answers 200 and stores
  nothing, which no capability token can report. It runs on the POST
  response, by which time the operation exists and is queued, so it
  **deletes** that operation as well as raising: refusing to await an
  operation does not stop it running, and running unordered is the harm
  being refused. The delete is best effort and the exception says
  whether it worked.
- `await_seconds=0` is how a chain link is submitted: it sets a deadline
  already reached, so the call returns the operation as created.
  Awaiting each link as it is submitted defeats the chain entirely. This
  is the idiom the repository publishes in place of a submission helper.
- The chain walk must never resolve a UUID the caller did not submit. A
  chain may cross namespaces, and doing so would turn a reporting helper
  into a question about authorisation.

## Transient Capacity Refusals

`Client(retry_transient_capacity=True)` waits out a `507` the server has
marked as transient. What the server publishes and what a caller should
expect is in [transient-capacity-retry.md](transient-capacity-retry.md).
These invariants in `_request_url()` read as tidy-up targets and are
not:

- The gate is the `"transient": true` marker in the body, never the
  status code. An older server marks nothing and a proxy's HTML error
  page parses as nothing; neither is a promise that waiting will help,
  so both must keep raising immediately.
- The `507` clause clamps its sleep to the remaining budget where the
  `406` clause immediately above it sleeps a whole second regardless.
  The two look like they should be harmonised. They should not: a `406`
  overshoots by at most a second, a 15 second sleep by enough for a
  caller to notice.
- There are two bounds, and they are not redundant.
  `TRANSIENT_RETRY_MAXIMUM_ATTEMPTS` is what replaying costs the
  cluster, the deadline is what the caller asked to wait. Without the
  cap an hour of `ASYNC_BLOCK` is ~240 replays of a request the server
  creates and discards an instance record for each time; without the
  deadline a caller's budget would not be honoured at all. The cap is 5
  because that is what a 60 second `ASYNC_PAUSE` budget could already
  spend, so adding it took no attempt away from any waiting strategy.
  Whichever bound is reached first re-raises the server's own refusal.
- The deadline bounds the sleeps, not the request which follows the
  last of them. When less than `Retry-After` remains the sleep is
  truncated and one more attempt is made, so a call can return a round
  trip after its deadline. Raising instead would be a behaviour change,
  not a tidy-up.
- `TRANSIENT_RETRY_MINIMUM` exists so that `Retry-After: 0` cannot turn
  the retry into a busy loop against a server which is already out of
  capacity. `TRANSIENT_RETRY_MAXIMUM` is 60 because that is the whole
  budget `_calculate_async_deadline()` gives `ASYNC_PAUSE`, so one sleep
  can never exceed what the caller asked to wait in total.
- An `ASYNC_CONTINUE` client passing no deadline of its own never
  retries, because `_calculate_async_deadline()` returns `-1` and the
  deadline is already in the past. That is correct -- the strategy means
  the caller is not waiting for anything -- and is deliberately not
  special cased.

The marker is a contract, not just a hint. Because the client replays
the request byte for byte and gates on the marker rather than on an
endpoint list, a server may set `"transient": true` only on a refusal
which committed no part of the request. Today only the scheduler refusal
is marked. Anything which appends or mutates -- `send_upload()`, whose
natural refusal is also a `507` -- must be made replay safe before it is
marked.

Only the delta-seconds form of `Retry-After` is parsed. RFC 9110 also
allows an HTTP-date; not implementing it is a decision, not an
oversight, because the server sends a fixed `15` and anything
unparseable falls back to that same number. The flag is library-level:
`main.py` does not set it, so `sf-client` behaviour is unchanged.

## Human Login and the Credential Cache

[human-login.md](human-login.md) is the reference. These are the
invariants which read as tidy-up targets:

- The cache file's and directory's modes are **decided by
  `CACHE_FILE_MODE` and `CACHE_DIRECTORY_MODE`, and applied before the
  first write**: the directory's by `os.mkdir()`, the file's by
  `os.fchmod()` on the descriptor `mkstemp()` returns. There must be no
  instant where a namespace key is in a file another user can open,
  which is why the file's mode is set on the descriptor rather than on
  the path -- it is not a create-then-`chmod`, and reading it as one and
  tidying it away reintroduces the window. The constants must stay
  wired to those two calls: `CACHE_FILE_MODE` being declared, documented
  and passed to nothing was the bug, because editing it did nothing at
  all. `credentials.py` says so where somebody would otherwise undo it.
- `check_capability()` matches a **whole token**, not a substring, and
  the lookbehind and lookahead are load-bearing: `human-login` is a
  prefix of `human-login-metadata`. Simplifying it back to `in` makes a
  cluster which advertises only the metadata route pass a check for the
  mint.
- Two sets name the verbs `main.py` must not build a client for, and
  they are kept apart on purpose. `COMMANDS_WITHOUT_A_CLIENT` in
  `auth.py` is the verbs which *cannot* resolve a credential -- `logout`
  is there because it is the remedy for a cache every other verb refuses
  to read, so building a client would make the remedy fail for the same
  reason as the problem. `CLIENT_FREE_COMMANDS` in `main.py` is that set
  plus `version`, which can resolve one perfectly well and simply has no
  use for it. `main.py` tests the second. Folding `version` into the
  first would make its name a lie.
- The cache sits **between the environment and the two configuration
  files** in credential precedence, and the environment's namespace and
  key are read whether or not the environment also names the cluster. An
  automated caller which exports `SHAKENFIST_KEY` must never run as
  whoever last logged in on the machine.
- The one exception to that position: a caller which pinned a
  **credential and no cluster** asks the configuration files for its
  cluster before the cache, and the cache last of all. A namespace key is
  scoped to the cluster which minted it, so taking the cluster from a
  login would send a pinned key to a host nobody named -- which can only
  refuse it, after the secret has already crossed to it. The cache then
  supplies the cluster and never either half of the credential.

## Rendering What Something Else Supplied

[namespace-keys.md](namespace-keys.md) and
[human-login.md](human-login.md) describe what these fields are. The
invariant is about who escapes them, and it reads as two helpers doing
one job:

- There are **two spellings on purpose**, and collapsing them to one
  reintroduces a bug. `util.printable()` drops the characters a
  terminal escape sequence is built from -- everything below `0x20`,
  `DEL`, and the C1 range -- but **keeps newline and tab**, because it
  was written for the prose a login says to a person and that prose is
  laid out with them. `util.field()` is `printable(single_line=True)`
  and turns those two into spaces as well. Every rendered field goes
  through `field()`. Dropping `single_line=True` because "printable
  already strips the control characters" leaves a value able to **forge
  a record**: a key name of `evil\nkeyname` prints as a second row the
  cluster never sent, in the comma separated mode most likely to be
  read by a script. Disarming a sequence and forging a record are two
  halves of one threat and need both halves of the rule.
- **Both live in `util.py`, and the command groups bind the names
  rather than redefining them.** `commandline/namespace.py` and
  `commandline/auth.py` each do `_field = util.field`, because a
  per-module wrapper -- even one that is only
  `printable(value, single_line=True)` behind a docstring -- is the
  same drift that moved `printable()` out of `auth.py` in the first
  place, one level up. #471 extends the rule to nine more command
  groups: that is nine bindings, not nine copies.
- **Three classes of character go, not two.** C0, `DEL` and C1 are the
  ordinal test. The other two are named in `_UNICODE_DISPLAY_CONTROLS`
  because they are outside those ranges and would otherwise survive:
  the **bidirectional overrides and isolates** `U+202A-U+202E` and
  `U+2066-U+2069` (Trojan Source, CVE-2021-42574), which reorder what
  is displayed without changing what was sent -- so a name can be made
  to read as a different one, and an unterminated override carries past
  the end of its field -- and the **line and paragraph separators**
  `U+2028` and `U+2029`, which several pagers and editors break a line
  on, which is record forging spelled in a character the newline test
  does not see. These five are dropped in **both** modes, unlike
  newline and tab, because nothing in this client lays anything out
  with them. The cost is accepted and not overlooked: a metadata value
  holding genuine right-to-left prose renders in its stored character
  order rather than its display order, and `--output json` is the
  faithful mode. What this client renders is identifiers, scopes,
  states and operator-set metadata, so a name which cannot lie about
  itself is worth more than correct bidi rendering of one.
- **Every field, not every value a reader thinks is structured.** The
  rule is that each field one of those command groups renders outside
  the JSON mode is escaped -- including the ones the schema sends as a
  number, such as an event's `duration` and a claim's `uuid`. A field
  whose safety rests on the sender having chosen to send a number is
  not covered by the rule, and it is the field a reader tidies the call
  away from.
- **The JSON renderers need neither.** `json.dumps()` with
  `ensure_ascii` at its default escapes every character outside
  `0x20-0x7e`, which is the whole of C0, `DEL` and C1. This is why
  `_key_provenance()` escapes its string fallback and not the object
  branch the schema actually sends, and why `--output json` is the
  answer to a field which may contain a comma: the comma separated
  modes have never been quoted CSV, which is a property of the format
  rather than of the value.
- `apiclient.py` composes **no cluster-supplied text into an error
  message**, which is why `_unconfigured_advice()` counts the cached
  credentials rather than naming one. `util` imports `apiclient`, so
  `printable()` cannot be reached from there, and an error path is the
  wrong place to invert that import. The one exception is deliberate
  and documented on `_actual_request_url()`: `body_is_sensitive`
  suppresses *logging* of a body, and a non-2xx response on the same
  route still reaches the terminal as `APIException`'s text. Redacting
  that would cost the diagnostics on every ordinary failure to guard
  against a server echoing a submitted key, which is not this client's
  behaviour.
- **Every `OUTPUT == 'json'` branch prints.** `get-metadata` returned
  its document instead, and click discards a command's return value in
  standalone mode, so the verb emitted nothing -- in the one place the
  advice above sends a reader, since free-form metadata is where a
  comma actually turns up. It was the only one of the package's sixty
  one JSON branches that returned rather than printed.
- The scope is **two command groups**, not ten. The other nine render
  cluster-supplied fields raw, which is
  [#471](https://github.com/shakenfist/client-python/issues/471), and
  separator quoting is
  [#472](https://github.com/shakenfist/client-python/issues/472).
  `sanitize_terminal_bytes()` is the unrelated bytes-level cousin for a
  VM's console output, where a whole sequence has to be removed rather
  than merely disarmed.
