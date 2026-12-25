# The engine of OX

On the machine running Codex, use `ox-runtime login openai-codex-device`,
approve the displayed code and check `ox-runtime logged-in` for
`openai-codex`. Request a fresh code by running the same login command again.
The guide covers terminal and engine-only installs, WSL, resident services
and end-to-end checks. [OX setup](https://docs.monolex.ai/guides/ox)

Use `ox-runtime --help` and `ox-runtime host --help` for the installed
binary's exact command surface. This package is the engine: the service that
keeps the conversations, and the client a window or a script speaks through.
`ox` and `02` are the programs with a screen.

The Linux glibc2.31 channel is an explicit ABI build of the pinned source.
Install through OpenCLIs, then verify the selected generation and executable
hash before starting a Host. Existing Hosts retain their original executable.

Use an explicit private runtime root and a separate workspace. Provider login
and account credentials remain with their native owners.

Other machines need no setup beyond signing in. Install Monosystem and run
`monosystem login` with the same account on each machine. A running Host then
finds every other running Host of the account by itself, and a `Task` can name
any of them. A connection opens when there is work for that machine and comes
back by itself after either side restarts. `remote_agents` in the settings
lowers what an agent from another machine may do on this one: `full` (default),
`folder` or `off`.

Stop only the exact owned Host through its native control socket after its work
has settled.
