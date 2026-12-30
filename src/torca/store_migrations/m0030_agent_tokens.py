"""Agent tokens (MCP-TOKENS): tokens that can only be used for MCP, in their own table.

``host_tokens`` is not changed. Only a prefix and a salted hash are stored, with the name the
person gave the token and the repositories (``repos_json``, a JSON list of names) it may add
tickets to.
"""

STATEMENTS: tuple[str, ...] = (
    "CREATE TABLE agent_tokens ("
    " id INTEGER PRIMARY KEY,"
    " name TEXT NOT NULL,"
    " prefix TEXT NOT NULL UNIQUE,"
    " hash TEXT NOT NULL,"
    " repos_json TEXT NOT NULL DEFAULT '[]',"
    " created_at TEXT,"
    " created_by TEXT,"
    " last_used_at TEXT,"
    " revoked_at TEXT)",
    "CREATE INDEX agent_tokens_name ON agent_tokens (name)",
)
