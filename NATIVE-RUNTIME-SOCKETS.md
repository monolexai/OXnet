# Native runtime sockets

`OX_RUNTIME_SOCKET_DIR` selects the shared root RPC socket directory. Its
default is `<OX_HOME>/runtime/sockets`. `OXV1_ROOT_SOCKET_DIR` selects a short
absolute directory for OXv1 session root sockets when a long data path would
exceed the Unix socket path limit. Use a private directory owned by the account.

`OXV1_HOST_SOCKET` names an existing host endpoint and `OXV1_HOST_ROOT`
selects host data. Changing the session socket directory applies to new
processes. Existing roots keep their data and endpoint identities. Credentials
use the independent `ox-auth` configuration.

See the [client command reference](client/src/initiate/initiate.md) and the
[resident service guide](https://docs.monolex.ai/guides/oxnet#run-a-resident-service).
