# Throwaway TLS material of the test broker

The three `server.*` files in this directory are the only ones the suite uses,
and they are tracked on purpose: the local TLS listener and CI both need a
certificate that already exists, so `tests/broker.py` can point Mosquitto at it
without a generation step in the workflow.  `tests/gen_cert.py` writes them
again on demand - whenever the material is missing or a maintainer wants a fresh
serial - and the `.gitignore` next to them re-allows exactly those names so that
a developer's own certificate dumps never slip into the tree.

- `server.key` - the private key, generated on the fly (2048-bit RSA).
- `server.crt` / `server.pem` - the self-signed certificate and the bundle
  Mosquitto reads; valid for ten years, covering `localhost`, `127.0.0.1` and
  `::1`, which is what the hostname-verified and the `tls_insecure` cases need.

Regenerate deliberately, and only before a release round:

```sh
python tests/gen_cert.py
```

These files are a test credential and never a deployment secret, which is why
they can be public (see the privacy notes in the top level README).
