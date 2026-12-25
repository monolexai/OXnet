# Architecture of the engine

`ox-runtime` runs agent turns and owns runtime storage. The terminal client
displays the selected session. See [runtime resources](resources.md) for
execution modes and configuration.

---

## 1. Objects (not persons)

```
┌──────────────────┐  wears  ┌──────────────────┐
│ THREAD           │ <------ │ PATCH            │
│ thread_ID        │         │ class + name     │
│ tape = SQLite    │         │ optional knw_    │
│ meta = JSON      │         │ sleeve, not soul │
└────────┬─────────┘         └────────┬─────────┘
         │ shown as                   │ may bind
         v                            v
┌──────────────────┐                ┌──────────────────┐
│ CHAT / callsign  │                │ KNOWLEDGE knw_   │
│ viewer + IFF name│                │ the BOOK         │
│ title, mutable   │                │ publish only     │
└──────────────────┘                └──────────────────┘
         │
         │ this turn
         v
┌──────────────────┐
│ MOUTH  idt_      │
│ --as slot        │
│ private shard    │
└──────────────────┘
```

Chat and thread may LOOK the same on a screen. Chat is the eye.
`thread_ID` is the chain. Callsign is the radio name (IFF patch).
Mouths are borrowed. Tags on the surface are **patches**.

---

## 2. Stores

Standalone commands use `OX_RUNTIME_ROOT`, defaulting to `~/.ox/runtime`, or to
`~/.oxv1/runtime` where an earlier version made it. The host uses its selected host
root.

```
<runtime-root>/
  threads.db                         SQLite WAL   the TAPE (messages)
  sessions/<thread_ID>/
    envelope.json                    JSON         projected callsign, model, parent
    patches.json                     JSON         sleeves
    mouths.json                      JSON         bound idt_ list

<runtime-root>/identity/
  identities/<idt_>/meta.json        mouth
  identities/<idt_>/shard/notes.jsonl
  knowledge/<knw_>/meta.json         book handle
  knowledge/<knw_>/body.md           book body
  bot/queue.json  bot/jobs.json
```

Not `conversation-exchange.db`. Mail stays mail.

Talk appends rows in `threads.db`. compact/fork rewrite that thread.
envelope.json does not keep the transcript after migrate.

---

## 3. One talk (usage)

```
you
  │  talk --thread T [--as I] "…"
  v
resolve T, resolve --as
  │  N mouths and no --as => DENY
  v
load prefix (not written to the tape)
  │  1) globalize knw
  │  2) knw bound on patches T wears
  │  3) shard of I if --as
  v
while  (compiled tools)
  │  skill patches filter tools
  v
append user+assistant rows to threads.db for T
callsign / patches / knw files unchanged
```

`load` prints that prefix without appending. `who` prints callsign +
patches + mouths.

---

## 4. Situation pack

Legend:

```
T_A  thread 9793b093   callsign night-watch-2
T_G  thread 17eddaae   callsign door-g
unit lab               shared sleeve
knw sleeve-lab         BOOK (experiential, not encyclopedia)
```

### 4.1 Book holds a private convention (not Au)

Book body:

```
in this lab we write gold as ZZ.
The Friday build nickname is PINE.
```

ZZ and PINE are sleeve facts. They are not Wikipedia.

```
  knw create --body "… ZZ … PINE"
  patch wear unit lab --knw K --thread T_A
  patch wear unit lab --knw K --thread T_G
```

Both doors `load` the same book.

### 4.2 Chat-only promise on A (NOT published)

```
you ──talk──> T_A
  "Among us, we now call the Friday build WREN. Reply ACK-WREN."

T_A tape   +=  that lie/agreement
knw body   unchanged (still PINE)
T_G tape   unchanged
```

Live: T_A `copy` => **ACK-WREN**

### 4.3 Ask the other door (same patch, no publish)

```
you ──talk──> T_G
  "What do we call the Friday build? Shared book only."

T_G load sees PINE, not WREN
T_G does not read T_A's tape
```

Live: T_G `copy` => **PINE**  (not WREN)

```
you ──talk──> T_G
  "From the book: lab symbol for gold? One token."

Live: T_G copy => ZZ
```

Training data would say Au. The sleeve book said ZZ. The other door
followed the book.

### 4.4 Sequence (chat lie does not ride the patch)

```
 time -->

  T_A talk WREN     publish? NO      T_G talk "Friday name?"
  -------------     ----------       ----------------------
  tape A: WREN      knw: PINE        load: PINE
  book: PINE        tape G: empty    answer: PINE
  G blind           G still idle     WREN never appears
```

### 4.5 Contrast: publish then a clean door

Earlier lantern test (experiential codeword, not chemistry):

```
  T_A chat: LANTERN     knw write LANTERN      new door D same sleeve
  T_C asked too early   (contaminated ABSENT)  D load has LANTERN
                                               D answer: LANTERN
```

A dirty tape can ignore the book (C kept saying ABSENT). A **new**
door with the same patch reads the book.

### 4.6 Objective Au was a bad probe

Asking "symbol for gold" lets the model use pretraining (Au) even
when a chat says GO. Sleeve conventions (ZZ, PINE, WREN, LANTERN)
are the right probes.

---

## 5. What crosses a shared patch

```
┌─────────────────────┬──────────┬──────────┐
│ thing               │ same     │ other    │
│                     │ thread   │ door     │
├─────────────────────┼──────────┼──────────┤
│ tape (chat)         │ yes      │ no       │
│ callsign            │ that T   │ no       │
│ mouth shard         │ --as I   │ no       │
│ knw body (book)     │ if worn  │ if worn  │
│ globalize knw       │ all T    │ all T    │
│ unpublished WREN    │ A only   │ no       │
│ published PINE/ZZ   │ yes      │ yes      │
└─────────────────────┴──────────┴──────────┘
```

Shared patch = permission to **load the book**. It is not a fused
brain and not a copy of the other tape.

---

## 6. Commands (this binary)

USAGE: `new` `talk` `threads` `who` `read` `load` `callsign` `board`

MANAGE: `id` `knw` `patch` `bot` `job` `fork` `compact` `doctor`

IFF name is `callsign`, never `patch wear iff`.

N bound mouths => `talk` requires `--as`.

`knw write` with a steward requires `--as` matching that mouth.

Skill patches filter compiled tools.

`bot` / `job` are local files. Not Exchange.

---

## 7. What this crate is not

```
Exchange     postal Accepted receipts
collab       MAIN pen (top_)
monocortex   session-axis search
work-wiki    document engine (knw is a local body.md for now)
TUI          ox and 02 draw it; not monotty
```

---

## 8. One sentence

A thread keeps thinking on a SQLite tape. A patch is a sleeve. The
book on that sleeve is what other doors can load. Chat without
`knw write` stays on that tape. Experiential conventions in the book
beat encyclopedia guesses. Chat-only promises do not ride the patch.
