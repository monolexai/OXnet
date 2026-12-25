A hook is a program of yours that looks at what a conversation does. This one
sees every shell command first and can refuse it:

  {"hooks": {"PreToolUse": [{"matcher": "Bash", "hooks": [
    {"type": "command", "command": "$HOME/bin/check.sh"}]}]}}

It reads one line of JSON, tool_input.command is the command. Exit 0 lets it
run; exit 2 refuses it, and what it wrote to standard error is the reason.

https://docs.monolex.ai/guides/ox-hooks
