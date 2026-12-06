# Commands

For native Claude export/import/share/receive, provider selection and forwarded
launch flags, read [the command/provider matrix](PROVIDER_MATRIX.md).
`csl capabilities --json` reports shipped coverage; `csl sessions --provider
claude` lists native Claude sessions. The indexed librarian commands below
remain Codex-only unless the matrix explicitly says otherwise.

`csl convert` implements explicit canonical v2 conversion. `csl doctor` reports
continuity evidence without claiming live inference. See [commands and safety
contract](CONVERSION.md); use `--target` on import/receive for destination conversion,
while `--provider` remains a source filter/assertion.

`csl verify-live --allow-paid` runs bounded, synthetic model continuations in
isolated histories, not your personal sessions. It requires explicit budgets and
test credentials; see [live verification](LIVE_VERIFICATION.md) for setup,
flags, measured coverage and limitations. Ordinary `doctor` remains model-free.

Use these commands from a terminal or coding assistant to inspect, summarize,
trim and reopen conversations within the provider coverage above.

This project has two layers:

- `csl` / `codex_sessions.py`: local session librarian commands.
- `codex`: the native Codex CLI for opening, resuming, and forking sessions.

## Librarian Commands

### `migrate`

Batch migration of the normal interactive Codex resume list using the existing
share/receive operations and a small index:

```bash
csl migrate upload --dry-run
csl migrate upload
csl migrate upload --resume MIGRATION_ID
csl migrate download MIGRATION_ID --cwd ~/projects
csl migrate cleanup MIGRATION_ID
csl migrate cleanup MIGRATION_ID --confirm-restored
```

Connect both computers to the same private exchange first. Upload supports the
existing `--raw` and secret-review options. Download is safe to repeat. Cleanup
archives unchanged originals, never deletes them, and requires manual confirmation
that restoration works; native Codex may also archive spawned descendants.
See [migration scope and recovery](SHARING.md#computer-migration).

For recognized old portable Codex copies blocked by orphaned compaction metadata,
add `--repair-legacy-compaction` to upload/resume, export or share. This edits only
the export copy, preserves readable turns, labels missing hidden context and
refuses other damage. It cannot be combined with `--raw`.
See [the exact recovery scope](SHARING.md#legacy-compaction-recovery).

### `index`

Parse session files into `~/.codex/session_librarian.sqlite`.

```bash
csl index --prune
csl index --force
csl index --native
```

Flags:

- `--sessions-dir`: override the raw Codex sessions directory
- `--session-index`: override the native Codex session index file
- `--force`: re-parse all sessions even if unchanged
- `--prune`: remove DB rows for deleted session files
- `--native`: also refresh Codex's resume-picker metadata index using its native
  scan-and-repair API; requires Codex installed, without model calls or UUID changes

CSL's SQLite index and Codex's native picker index are separate. Imported files
can be addressable by UUID before a running Codex picker discovers them. Use
`index --native` on the destination to refresh both; close/reopen the picker
afterward. It does not delete or rewrite history, auth, settings or native DB
files directly. A failed native refresh exits with an error so it is not mistaken
for a successful repair.

### `search`

Search by topic, files, tags, thread name, messages, or commands.

```bash
csl search mongo
csl search "role charter"
csl search deployment database --project example-project
csl search --forks
csl search rubric sliders --turns-only --show-hits
csl search syntheval homepage --artifacts --show-hits
```

Flags:

- `--limit`: max rows returned
- `--project`: restrict to one inferred project
- `--forks`: only sessions with fork hints
- `--turns-only`: search only real user/assistant turns
- `--artifacts`: search only commands, commits, patches, and files
- `--type`: restrict evidence search to a hit type such as `commit_created`, `patch`, or `assistant_final`
- `--show-hits`: print matching evidence snippets under each result
- `--include-inherited`: include evidence inherited from fork ancestors
- `--no-dedupe`: show duplicate evidence across fork-chain copies
- `--verbose`: print more session detail

### `find-work`

Find sessions where work was actually done, instead of merely discussed.

```bash
csl find-work --repo syntheval_front --commit 1a64c9d
csl find-work --repo syntheval_front --file public/syntheval-home.css
csl find-work rubric sliders --repo syntheval_front
```

This command ranks artifact evidence higher than broad prose:

- `commit_created`: output from an actual `git commit`
- `patch`: `apply_patch` edits
- `file`: changed or referenced file paths
- `command`: shell commands
- `assistant_final`: final implementation summaries

Flags:

- `--file`: require a file/path fragment
- `--commit`: require a commit hash or message fragment
- `--repo`: restrict to a repo/path fragment
- `--type`: restrict evidence search to one hit type
- `--include-inherited`: include evidence inherited from fork ancestors
- `--no-dedupe`: show duplicate evidence across fork-chain copies
- `--limit`: max rows returned
- `--verbose`: print more session detail

### `pinpoint`

Assertively locate the most likely conversation when the memory is fuzzy.

```bash
csl pinpoint mongo 8.2 GLIBC_TUNABLES deployment.yaml --repo example_backend
csl pinpoint syntheval homepage rubric sliders --repo syntheval_front --ask
csl pinpoint --file k8s/mongodb/deployment.yaml SHSTK mongo
```

This command is designed for "I remember we worked on X" searches. It differs from `search` and `find-work` in four ways:

- It allows partial clue coverage and prints which clues were covered or missing.
- It ranks concrete work evidence, such as patches, commands, commits, and final verification, above general discussion.
- It groups likely fork-chain duplicates into one candidate family.
- It prints clarification questions when confidence is weak or the result set is ambiguous.

Flags:

- `--file`: file/path fragment that should appear in the evidence
- `--commit`: commit hash or message fragment that should appear in the evidence
- `--repo`: repo/project path fragment to constrain results
- `--require-all`: only show candidates covering every clue
- `--include-inherited`: include evidence inherited from fork ancestors
- `--ask`: always print clarification questions
- `--evidence`: number of evidence lines to show per candidate
- `--width`: max characters per evidence line
- `--limit`: max candidate families returned

### `recall`

Find conversations from approximate human memory.

```bash
csl recall "LinkedIn API token developer app connections" --anchor linkedin
csl recall "Syntheval homepage rubric sliders" --anchor syntheval
csl recall "Mongo Fedora yaml setting board" --anchor mongo --min-coverage 3
```

Use this before falling back to raw archive parsing. Unlike `search`, a quoted phrase is split into fuzzy clues and candidates are ranked by clue coverage.

This command is designed for "I remember talking about X" searches. It differs from `pinpoint` because it defaults to real user/assistant turns and is not primarily focused on concrete work artifacts.

Flags:

- `--anchor`: require the anchor term in every evidence hit used for scoring, useful for avoiding pollution from unrelated terms elsewhere in the same session
- `--must`: require a term somewhere in the candidate session
- `--min-coverage`: require a minimum number of covered clues
- `--turns-only`: search only real user/assistant turns. This is the v0.1.0 default;
  starting with v0.1.1, default recall also includes readable historical tool
  results with source lines and call IDs. Use `--type tool_result` for those alone.
  After upgrading, `csl index` refreshes older cached entries once, preserving notes.
- `--artifacts`: search only commands, commits, patches, and files
- `--all-types`: search every indexed evidence type
- `--include-context-packages`: include generated clean-clone/cut bootstrap context; excluded by default
- `--include-inherited`: include evidence inherited from fork ancestors
- `--ask`: always print clarification questions
- `--evidence`: number of evidence lines to show per candidate
- `--width`: max characters per evidence line
- `--limit`: max candidate families returned

### `patches`

Search only indexed `apply_patch` edits.

```bash
csl patches --file k8s/mongodb/deployment.yaml --contains GLIBC_TUNABLES
csl patches mongo:8.2 --repo example_backend
csl patches --session 019ddfeb --file deployment.yaml 8.2
```

This command is for file/change archaeology. It is narrower than `search` and `find-work`: every result is an actual patch hit, not a discussion or command.

When a searched term appears in removed patch content but not added content, CSL prints a warning. This helps catch remembered claims such as "we kept `mongo:8.2`" when the patch actually removed `mongo:8.2`.

Flags:

- `--file`: file/path fragment touched by the patch
- `--contains`: patch content term to require
- `--repo`: repo/project path fragment to constrain results
- `--session`: restrict to one session id, path fragment, or thread name fragment
- `--include-inherited`: include patches inherited from fork ancestors
- `--width`: max characters per patch snippet
- `--limit`: max patch hits returned

### `why`

Explain why one candidate session matched a query.

```bash
csl why 019e6eed compact homepage --artifacts
csl why 019e6eed rubric sliders --turns-only
```

Output includes identity details and indexed evidence hits (up to `--limit`, default 12).
For a selected session, inherited evidence is included by default and labeled
`[inherited]`, including in clones, forks and imports. `--exclude-inherited`
restricts evidence to that session's new activity; `--include-inherited` explicitly
selects the default. Global search/recall still exclude inherited copies by default
and preserve their duplicate controls. These filters do not delete source history.

`tool_result` is an evidence category: use `--type tool_result` with words from
the output. Searching the literal text `tool_result` remains valid but does not
implicitly select that category.

### `recent`

Show recently updated indexed sessions.

```bash
csl recent --limit 20
csl recent --project example-project
csl recent --forks
```

Flags:

- `--limit`: max rows returned
- `--project`: restrict to one inferred project
- `--forks`: only sessions with fork hints
- `--verbose`: print more session detail

### `cockpit`

Open an interactive terminal UI for browsing grouped sessions before deciding what to resume.

```bash
csl cockpit
csl cockpit syntheval
csl cockpit --project projects
csl cockpit --print --limit 20
```

The cockpit groups sessions by the naming convention when possible, for example:

```text
Syntheval / Screenshot Readiness
  MAIN 019e92d4  Main implementation, seeded demo and candidate workspace routing
  SESS 019e9d4a  Seeded demo surfaces and candidate workspace routing
```

Controls:

- `Left` / `Right` or `h` / `l`: move focus between the topic and session columns.
- `Up` / `Down` or `j` / `k`: move within the focused column.
- `Enter` on a topic: show the topic's sessions in a details popup.
- `Enter` on a session: show session details; pressing `Enter` again from that details popup resumes the session.
- `Esc`, `q`, or `Ctrl-C` inside details: close details without resuming.
- `/`: filter by terms.
- `a`: close the cockpit and run `codex resume --all` in the same terminal.
- `m`: mark the selected session as `MAIN` by appending a native thread-name row.
- `s`: mark the selected session as `SIDE`.
- `d`: mark the selected session as `DEPRECATE`.
- `q`, `Esc`, or `Ctrl-C`: quit.

Flags:

- `--limit`: max sessions loaded into the cockpit
- `--project`: restrict to one inferred project
- `--print`: print the grouped cockpit view without starting the interactive UI

### `show`

Inspect one session in more detail.

```bash
csl show 019d203b
csl show 019d203b --messages 20 --include-assistant
csl show 019d203b --tail 10 --include-assistant --reverse
```

Flags:

- `--messages N`: first N messages after role filtering (default 8)
- `--tail N`: last N messages after role filtering; mutually exclusive with `--messages`
- `--include-assistant`: include assistant messages as well as user messages
- `--reverse`: reverse the selected messages, after choosing the first/last N

N is a positive message count, not a count of exchanges or a separate allowance
per role. Output uses source-file order, labels roles and original message
positions, and reports the selected/total count. It reads the complete JSONL,
not the shortened index cache; unavailable source files fail explicitly. Repeated
messages are retained. Tool records are not turned into messages or executed.
`timeline` and cut numbering keep their existing behavior.

### `related`

Find likely related sessions and forks.

```bash
csl related 019cf844
csl related 019cf844 --limit 15
```

Flags:

- `--limit`: max related sessions returned

### `summarize`

Prepare compact context for a durable summary.

```bash
csl summarize 019d203b
csl summarize 019d203b --json --assistant-messages 6 --commands 20 --files 20
```

Flags:

- `--messages`: user-message count to include
- `--assistant-messages`: assistant-message count to include
- `--commands`: command count to include
- `--files`: file/path count to include
- `--json`: output machine-readable JSON context

### `annotate`

Persist a durable summary, tags, and notes.

```bash
csl annotate 019d203b \
  --summary "Debugged stuck Minikube pods and MongoDB startup behavior." \
  --tags "minikube, mongodb, kubernetes"
csl annotate 019d203b --notes "Main fix was around startup sequencing."
csl annotate 019d203b --clear
```

Flags:

- `--summary`: durable summary
- `--tags`: durable comma-separated tags
- `--notes`: durable operator notes
- `--clear`: remove durable summary, tags, notes, and summary timestamp

### `queue`

List sessions that still need durable summaries.

```bash
csl queue --limit 20
```

Flags:

- `--limit`: max rows returned

### `timeline`

Show numbered user/assistant turns for choosing a cut point.

```bash
csl timeline 019cf844 --width 180
```

Flags:

- `--width`: max characters shown per timeline entry

### `cut`

Create a safe cut package for a fresh session.

```bash
csl cut 019cf844 --to 14 --name before-deployment-changes \
  --next-prompt "Continue from this point and focus only on GTM strategy."
```

Flags:

- `--to`: include messages up to this timeline index
- `--name`: filename-friendly label for the cut
- `--next-prompt`: optional task to append to the context package
- `--output-dir`: where to write the Markdown cut package
- `--message-chars`: max characters per included message
- `--commands`: number of early commands to include
- `--command-chars`: max characters per included command

Output:

- Writes a Markdown context package under `~/.codex/session_cuts/` by default
- Prints a `codex -C ... "$(cat ...)"` command for starting a fresh session

### `native-cut`

Create an experimental native trimmed clone that may open with `codex resume`.

```bash
csl native-cut 019cf844 \
  --before-text "Yes, provide those 3 documents/artifacts..." \
  --name "Earlier deployment discussion"
```

Flags:

- `--before-text`: cut before the first user message containing this text
- `--name`: thread name for the synthetic cloned session
- `--new-id`: optional UUID override for the new cloned session

Behavior:

- Writes a synthetic JSONL session under `~/.codex/sessions/YYYY/MM/DD/`
- Rewrites session metadata with a new id and `forked_from_id`
- Appends a new entry to `~/.codex/session_index.jsonl`
- Reindexes the new session into the librarian DB
- Creates the new file exclusively with permissions `0600`; does not overwrite
  active or archived UUIDs
- Prints a `codex resume` command for the new cut

The following visibility modes apply to `native-clone`, not `native-cut`.

Visibility modes (Codex only, experimental):

| Mode | Native storage/source | Expected default picker behavior |
| --- | --- | --- |
| `interactive` | `sessions/`, source `cli` | Listed as a normal interactive session |
| `agent` | `sessions/`, source `exec`, originator `csl_agent_fork` | Excluded unless non-interactive sessions are requested |
| `archived` | `archived_sessions/`, source `cli` | Excluded from active listings |

```bash
csl native-clone SOURCE_UUID --visibility agent --name "Agent analysis"
codex exec resume --all NEW_UUID 'Investigate the requested topic'
codex resume --all --include-non-interactive
csl native-clone SOURCE_UUID --visibility archived --name "Archived snapshot"
csl native-clone ARCHIVED_UUID --visibility interactive --name "Active copy"
```

`--all` removes cwd filtering; it does not itself include non-interactive sessions.
UUIDs remain explicitly addressable, CSL can list/search indexed agent forks,
and export/share still find archived UUIDs. The default CSL index covers active
history: `index --prune` can remove an archive's DB row, but `native-clone` can
still recover its UUID directly from disk. To browse archives in CSL, index that
directory explicitly. Archive recovery above creates a new active UUID and
leaves the archived snapshot unchanged; unarchiving through another client can
make that existing session visible again.

The agent mode is a native source classification, not an invented `hidden` bit
or security boundary. Use non-interactive continuation for agent work. Explicit
interactive access is allowed; different clients/versions can change source or
archive state. No promise of permanent invisibility applies after another tool
rewrites metadata. No ephemeral mode or automatic archive-after-execution is
implemented. No auth files or settings are copied, no tools/inference run during
cloning, and existing approvals/sandbox defaults are not bypassed.

Offline native regression tests on Codex 0.166.0 checked default and explicit
source listings, UUID resume with retained history, a complete continuation via
a localhost simulated Responses server, and restart/reload. The agent fork
remained excluded; archived records remained separately discoverable. This is
not a paid-provider test or a guarantee for every historical/future CLI version.
Run them with `CSL_RUN_CODEX_NATIVE_TESTS=1 python3 -m unittest discover -s tests
-p test_clone_visibility.py -v`.

### `export` And `import`

For private GitHub transfer, each team connects its own existing exchange.
Replace `OWNER/PRIVATE-EXCHANGE` with that private repository. Installing CSL from
the public code repository requires no invitation; sharing/receiving requires
your own GitHub authentication and access to the private exchange. Read access
permits receiving; publishing requires write access. No repository or permission
is created automatically.

With the appropriate access, use:

```bash
csl team connect OWNER/PRIVATE-EXCHANGE
csl share SESSION_UUID --title "Team context"
csl inbox --json
csl receive csl-SHARE_ID --cwd ~/Documents/projects --open
```

Use a real local session ID for `SESSION_UUID` and the ID printed by `share` or
`inbox` for `csl-SHARE_ID`; the `--cwd` directory must exist locally.
`team status` checks the connection. `share` supports several selectors and
`--raw`. `inbox --limit N` bounds the metadata listing. `receive --new` makes a
fresh copy instead of reusing an existing import. See [SHARING.md](SHARING.md).

Transfer native conversation history between teammates without transferring their
accounts or local Codex databases:

```bash
csl export SESSION_UUID --to ~/Downloads
csl export SESSION_UUID ANOTHER_SESSION_UUID --to ~/Downloads/handoff.csl.zip
csl import ~/Downloads/handoff.csl.zip --list
csl import ~/Downloads/handoff.csl.zip --cwd ~/Documents/projects --open
```

Export defaults to portable mode; add `--raw` to retain encrypted reasoning.
Import always creates fresh UUIDs. Full details: [TRANSFERS.md](TRANSFERS.md).

### `native-clone`

Create an experimental full native clone that may open with `codex resume`.

```bash
csl native-clone 019cf844 \
  --name "Independent continuation"
```

Flags:

- `--name`: optional thread name for the cloned session
- `--new-id`: optional UUID override for the new cloned session

Behavior:

- Copies the full selected JSONL session
- Rewrites session metadata with a new id and `forked_from_id`
- Appends a new entry to `~/.codex/session_index.jsonl`
- Reindexes the new session into the librarian DB
- Prints a `codex resume --all <new-session-id>` command

Account-switch note:

- If the source session came from another local ChatGPT/Codex account on the same PC, inspect the JSONL first. Forked sessions can contain multiple inherited `session_meta` rows, and a plain `native-clone` may preserve stale ancestry or working-directory state. Use the "Clone Between Local Codex Accounts" workflow in `docs/SESSION_WORKFLOWS.md`.

### `stats`

Show aggregate statistics for the local index.

```bash
csl stats
csl stats --limit 10
```

Flags:

- `--limit`: how many top projects/tags to show

## Search And Matching Model

Search is weighted across:

- thread name
- heuristic summary
- durable summary
- heuristic tags
- durable tags
- user messages
- commands
- files

Related-session detection uses a simple score based on:

- same session id
- same thread name
- same inferred project
- overlapping tags

Fork hints are heuristic and come from raw text or thread-name signals suggesting a fork or branch.

## Native Codex Commands

Resume a specific session or fork:

```bash
codex resume --all <session-id>
```

Fork a specific session:

```bash
codex fork --all <session-id>
```

Open the interactive picker across all working directories:

```bash
codex resume --all
```

Start a fresh session from a safe cut package:

```bash
codex -C /path/to/project "$(cat ~/.codex/session_cuts/some-cut.md)"
```

## NATS message purpose

On a matched NATS client and control server, choose the kind by what the message does.

- **Task** (normal, the default) is for implementation work: you and the agent are on track with a task or item list, and the message carries assignments, progress, PRs, SHAs, or completion reports. It uses the orchestrator digest and reaches workers immediately.
- **Urgent** is an exception for a blocker, a needed approval, security, or a failed operation. Use `--urgent --reason blocked|approval|security|failure`. The hourly limit applies. Use `--note "short explanation"` to put context above the message the recipient sees.
- **Dialog** (live conversation) is for questions, investigations, asking for something, alignment, and decisions: anything that needs an immediate answer. Answer a dialog in dialog. Use `csl send --dialog` or `csl reply <id> --dialog` with the usual sender, target and text. It delivers immediately in both directions. It has no topic, open or close step, required reason, or hourly limit.

A bare reply inherits dialog. Use `--task` to return a reply to task delivery. `--now` is an alias of `--dialog`. The send receipt reports the effective `kind`.

Add `--agreed "one-line summary"` to a dialog message to record a decision with that message. `csl agents history --agreed` lists retained decisions visible to your endpoint, with optional `--with`, `--since`, or `--last`.

Use `csl agents delivery AGENT immediate` or `csl agents delivery AGENT grouped:15` to set and read back an agent's mode. The agent or one of its coordinators can run it using their own enrollment. Comms-orchestrator can use the scoped owner route with `--delegate-creds PATH --nats-config PATH`. A successful result includes the agent name and the mode confirmed by readback.
