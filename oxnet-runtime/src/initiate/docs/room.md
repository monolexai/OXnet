# Shared tape vs shared book (Grok group room)

Grok: a group **is** an agent with its own `store.db`. Members take
turns. Prompt tag `[Group chat: "name" - with …]`. Nested groups
refused. Caps: 3 rounds, 24 history. Member private DMs stay private.
Each member's store.db also keeps **that mouth's own** group turns,
tagged `[Group chat:]`. Not a dump of the whole room into every 1:1.

Rebels: a **room** is a thread with `room=true` and two+ mouths.
Same `thread_ID` tape. Book patches are a different surface.

```
  BOOK sleeve (unit pulse -> QUILL)
       │
       ├─ outside door   talk => QUILL
       └─ (does not see room CEDAR)

  ROOM tape  thread 838576e2  callsign lab-room
       │
       ├─ [alice] CEDAR
       └─ [bob]   asks nickname => CEDAR
```

Live (talk/copy):

- alice on room: ACK
- bob on **same** tape: **CEDAR**
- outside, pulse book only: **QUILL** (not CEDAR)

Commands: `room create|add|say|log|round` and `id home IDT`.

Grok user message => every member takes a turn (`orderRoundSpeakers`).
`room say TEXT` (no --as) appends `[user]` then each mouth speaks on the
same tape (the store's default model). `room say --as IDT TEXT` that mouth
speaks, then the others reply.

Live g46-talk5 / g46-all (grok-4.6): user pick a fruit; both mouths Apple on the
room tape. Member while runs on **home**, visible line copied to the room
(Grok: model on member, SendMessage to room). `(pass)` is not copied.
`@only-bob` wakes only bob (live mention-clean: room has [only-bob] blue;
alice home untouched).

Grok dual write (here):

- ROOM tape: every `[name]` line (group UI).
- HOME tape per mouth: that mouth's own turns tagged
  `[Group chat: "room"]`. Bob does not get Alice's lines on bob home
  until bob speaks; he reads Alice on the room tape on his turn.

Live MAPLE: alice home tagged; bob home empty until bob spoke.

## Mixed tags in one room (the sleeve advantage)

Grok has no first-class tag. Shared memory is user/project union or
paste-into-chat.

Here the room tape is shared, but **load is per speaker**: room
patches union that mouth's **home** patches. Extra tags stay off the
tape.

```
  mixed-room tape (no unit sleeve on the room thread)
       │
       ├─ mix-alice  home wears pulse  => QUILL
       └─ mix-bob    home wears lab    => NONE ZZ
```

Live:

- `load --as mix-alice` on mixed-room: pulse QUILL (not PINE)
- `load --as mix-bob` on mixed-room: lab ZZ/PINE (not QUILL)
- alice `room say` pulse name => **QUILL**
- bob `room say` pulse then gold => **NONE ZZ**

Same chat. Different books. Same-tag mouths in a mixed room share a
book without putting it in the transcript and without forcing it on
mouths that do not wear that tag.
