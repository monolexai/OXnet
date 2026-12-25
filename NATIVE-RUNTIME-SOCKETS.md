# Native runtime sockets

`OX_RUNTIME_SOCKET_DIR` selects the shared root RPC socket directory. Its
default is `<OX_HOME>/runtime/sockets`. The sockets of open conversations lie in
`roots` of the host's folder, also when that path is longer than the address of a
Unix socket takes. `OX_ROOT_SOCKET_DIR` names another absolute directory for
them. Use a private directory owned by the account.

`OX_HOST_SOCKET` names an existing host endpoint and `OX_HOST_ROOT`
selects host data. Changing the session socket directory applies to new
processes. Existing roots keep their data and endpoint identities. Credentials
use the independent `ox-auth` configuration.

See the [client command reference](client/src/initiate/initiate.md) and the
[resident service guide](https://docs.monolex.ai/guides/ox-machines#keep-ox-running-on-a-server).
