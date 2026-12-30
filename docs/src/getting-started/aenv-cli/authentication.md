# Authentication

## `aenv auth`

Save the server URL and API key. Credentials are stored at `~/.config/aenv/credentials` (mode `0600`).

```bash
aenv auth
# AENV server URL [http://localhost:8000]: The address of the AgentENV server
# API key: <the server's configured or generated API key>
```

## HTTPS with a private CA

`aenv` reads the system CA store. If you see `UnknownIssuer`, check that the gateway serves its intermediate certificates and that your system trusts the issuing root CA.

To use a PEM bundle for a single command, set `SSL_CERT_FILE` to a bundle
that includes all the roots you need. This overrides the default CA paths.

```bash
SSL_CERT_FILE=/path/to/ca-bundle.pem aenv ls
```
