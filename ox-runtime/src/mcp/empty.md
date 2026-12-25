An MCP server gives a conversation more tools: a browser, an issue tracker, a
database. This one drives a browser:

  {"mcpServers": {"playwright": {
    "command": "npx", "args": ["-y", "@playwright/mcp@latest"]}}}

An address works too: {"linear": {"url": "https://mcp.linear.app/mcp"}}.
ox mcp starts every server and says what came of it.

https://docs.monolex.ai/guides/ox-mcp
