# Gateway

The gateway is the Bridge's HTTP endpoint that worker hosts call (SPEC §10.1). Each worker host has
its own token, so one host can be cut off without touching the others.

## Tokens

A token looks like `torca_h_` followed by 43 random characters. The Bridge store (`torca.db`) keeps
only its first 12 characters (the *prefix*, used to find it) and a salted scrypt hash, so a copy of
the store or of a backup does not give access to the gateway.

Create a token on the Bridge and copy it to the worker host:

```sh
torca hosts token add worker-1
```

The token is printed once, on stdout, and is never logged; it cannot be shown again. If it is lost,
add a new one and revoke the old one. A host may hold several tokens at once, which lets you replace
a token without a pause: add the new one, switch the worker to it, then revoke the old one.

List the tokens (host, prefix, created, last used, revoked); the list never shows a token:

```sh
torca hosts token list
```

`last used` is updated at most once a minute per token.

Revoke one token by its prefix, or every token of a host by the host's name:

```sh
torca hosts token revoke torca_h_AbCd
torca hosts token revoke worker-1
```

A revoked token is refused from then on; revoked tokens stay in the list. Every command takes
`--json`. `revoke` exits with code 6 when no valid token matches.
