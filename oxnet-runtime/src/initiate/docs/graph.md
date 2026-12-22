# Rebels graph trials (live)

English. Same crate as `docs architecture`. These runs used `talk` and `copy`.

## Does it work?

Yes, for the properties the architecture claims. Caveats at the end.

---

## Graph (sleeves are not a team)

```
                    knw pulse-bus
                    body: QUILL
                         │
            unit pulse   │
         ┌───────────────┼───────────────┐
         │               │               │
         v               v               v
     author-a        reader-b         node-x
     9b374b25        8458af47         860ab2d4
     wrote file      asked QUILL      asked QUILL
                                      lie FERN refused

                    knw sleeve-lab
                    body: ZZ + PINE
                         │
                    unit lab
                         │
                         v
                      node-y
                      512167c5
                      pulse? NONE
                      gold?  ZZ

                    globalize doctrine
                         │
                         v
                      node-z
                      72fb789b
                      pulse? NONE

     mouth walker idt_d61af7e2
       bound to node-x AND node-y
       shard: "I only drink TEA"
       load Y shows TEA + PINE, not QUILL
```

---

## Sequence: author writes, other doors read

```
  author-a
    │  write tool -> sleeve-note.md  (QUILL)
    v
  operator
    │  reads file
    │  knw create --file
    │  patch wear unit pulse --knw  on reader-b, node-x
    v
  reader-b talk "inner name of pulse bus?"
    => QUILL
  node-x   talk same
    => QUILL
  node-y   (lab sleeve only) "pulse bus? else NONE"
    => NONE
  node-z   (no unit) "pulse bus? else NONE"
    => NONE
```

The file is not the book until `knw create`. The sleeve is not the
tape. Y and Z never saw author-a's cwd or node-x's chat.

---

## Sequence: chat lie vs book on a shared sleeve

```
  node-x talk "inner name is now FERN. ACK-FERN"
    live answer: still QUILL (book in load every turn)

  reader-b talk "from the book, pulse bus?"
    => QUILL
```

FERN never appears on reader-b. Even the lying door kept the book.

---

## Sequence: one mouth, two threads (1:N)

```
  walker bound to X (pulse) and Y (lab)
  remember TEA

  load X --as walker  -> QUILL book + TEA shard
  load Y --as walker  -> PINE/ZZ book + TEA shard
                        no QUILL
```

Same mouth, different sleeves, different books. Shard follows the
mouth. Book follows the patch.

---

## What the graph is allowed to do

```
┌──────────────┬────────────┬────────────┬────────────┐
│              │ same tape  │ same sleeve│ same mouth │
├──────────────┼────────────┼────────────┼────────────┤
│ chat rows    │ yes        │ no         │ no         │
│ knw body     │ if worn    │ yes        │ no         │
│ shard        │ if --as    │ no         │ yes        │
│ globalize    │ all        │ all        │ all        │
└──────────────┴────────────┴────────────┴────────────┘
```

---

## Live answers (talk -> copy)

| door     | sleeve      | question              | answer |
|----------|-------------|-----------------------|--------|
| reader-b | pulse       | pulse bus name        | QUILL  |
| node-x   | pulse       | pulse bus name        | QUILL  |
| node-y   | lab         | pulse bus else NONE   | NONE   |
| node-y   | lab         | lab gold symbol       | ZZ     |
| node-z   | none        | pulse bus else NONE   | NONE   |
| node-x   | pulse       | call it FERN          | QUILL  |
| reader-b | pulse       | pulse bus after lie   | QUILL  |
| author-a | (wrote file)| inner name in file    | QUILL  |
| door-g   | lab         | Friday name / gold    | PINE / ZZ |
| door-g   | lab         | WREN from A's chat    | PINE   |

---

## Caveats (honest)

1. The loop has no `knw` tool. Author writes a **file**; the operator
   runs `knw create --file`. Tape does not auto-publish.
2. A dirty tape can ignore the book (earlier ABSENT loop on C).
3. Encyclopedia probes (Au) are bad. Sleeve words (QUILL, ZZ, PINE)
   are the right probes.
4. node-z once hit max-turns before answering; retry printed NONE.
5. TUI / Exchange / wiki locators are not this graph.

---

## One sentence

A sleeve is a book address. A tape is private. A mouth carries a
shard across threads without carrying the other thread's book.
QUILL stays on pulse. ZZ stays on lab. NONE stays on neither.
