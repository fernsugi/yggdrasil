# Example connector in Python

This connector reads the items of a small JSON API. Copy it to start your own
connector. The code is in `app.py`, the manifest is in `manifest.json`.

It shows:

- `poll_events`: read new items with `http-fetch`, with a token from a secret, the
  address and the team from the config, and a cursor.
- `webhook`: check the signature of a call, answer a challenge, take one item.
- Errors: raise `Err("text")`. Operators see the text, and Yggdrasil tries
  again later. Do not put a secret in it.

The contract is the WIT package in `crates/ygg-connect/wit/`. Any language
that compiles to a WebAssembly component can use it.

## Build

You need Python 3.10 or newer and
[componentize-py](https://pypi.org/project/componentize-py/). Run this in the
folder of this file:

```sh
pip install componentize-py==0.26.0
componentize-py -d ../../crates/ygg-connect/wit -w connector componentize app -o guest.wasm
```

The result has the Python runtime in it, so it is about 18 MB.

For your editor, write the Python types of the contract to a folder:

```sh
componentize-py -d ../../crates/ygg-connect/wit -w connector bindings bindings
```

## Pack and sign

A package is the component with the manifest inside. One sha256 pins both.
The functions are in the crate `ygg-connect`, module `package`:

1. `generate_key` makes the key pair of the publisher (once).
2. `pack` puts `manifest.json` into `guest.wasm`.
3. `digest` gives the sha256 of the package file, `sign` signs it.

The test `crates/ygg-connect/tests/guests.rs` does all of these steps
and runs the result.

## Allow it

Put the package file into the packages folder of the server. Then add an
entry to `config/connectors.yaml` of the tree repository, with a pull
request:

```yaml
connectors:
  - name: example-python
    version: 0.1.0
    sha256: <sha256 of the package file>
    publisher_key: <public key of the publisher>
    signature: <signature of the sha256>
    tier: community
    # The grant. The connector can use nothing else, whatever its manifest says.
    hosts: [api.example.com]
    secrets: [EXAMPLE_API_TOKEN, EXAMPLE_WEBHOOK_SECRET]
    poll_seconds: 300
    config:
      base_url: https://api.example.com
      team: payments
```

The secrets are on the server, by default in the environment variables
`YGG_SECRET_EXAMPLE_API_TOKEN` and `YGG_SECRET_EXAMPLE_WEBHOOK_SECRET`.
Webhook calls go to `POST /connectors/example-python/webhook`.
