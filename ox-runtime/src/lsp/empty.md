A language server tells the model which errors an edit left behind, while it is
still at work. This one is for Rust:

  {"lspServers": {"rust-analyzer": {}}}

OX knows rust-analyzer, typescript-language-server, gopls and pyright-langserver.
Any other needs its command and the files it is for:

  {"zls": {"command": "zls", "extensionToLanguage": {".zig": "zig"}}}

The server has to be installed. ox lsp starts every one and says what came of it.

https://docs.monolex.ai/guides/ox-language-servers
