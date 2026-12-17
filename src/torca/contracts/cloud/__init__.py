"""Protocol ``torca.cloud/1`` between the connector on a Bridge and torca Cloud (SPEC-R3-UI §3.4).

Modules:

- :mod:`~torca.contracts.cloud.base`: the protocol version, scopes, the record envelope and the
  base class of every record kind.
- :mod:`~torca.contracts.cloud.messages`: ``hello``, ``sync``, ``logs``, ``rotate``, ``bye``, their
  answers and the refusal.
- :mod:`~torca.contracts.cloud.signing`: canonical JSON and the exact bytes that are signed.
- :mod:`~torca.contracts.cloud.kinds`: one module per record kind, found by scanning the package.
- :mod:`~torca.contracts.cloud.requests`: one module per request's arguments, found the same way.
- :mod:`~torca.contracts.cloud.schema`: the JSON Schema published as ``docs/schemas/cloud-1.json``.

The wire format is described for other implementers in ``docs/cloud-protocol.md``. Like the rest of
:mod:`torca.contracts`, this package re-exports nothing and imports neither Prefect nor the store.
"""
