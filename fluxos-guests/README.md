# Test programs for FluxOS

Each one is a server and a client, which run in two HyperFlux VMs in `Packet` mode. The
first argument says which: `server` or `client`.

| Program | What it uses | Address of the server |
| --- | --- | --- |
| `tokio_net` | `tokio::net`, with the runtime of one thread and of many threads | 10.77.0.56 |
| `http` | an axum server and a reqwest client | 10.77.0.64 |

Start the client when the server has printed `server: listening`. Both have passed when
they have printed `client: all checks passed` and `server: done`.

To build them, put checkouts of these repositories next to each other, under these names:
`hyperflux`, `mio`, `socket2` and `tokio`. Then:

```sh
hyperflux/hyperflux/fluxos-std/build.sh
cd tokio/fluxos-guests && cargo build --release
```
