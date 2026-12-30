"""One module per group of tools. :func:`torca.mcp.server.build` imports every module of this
package and calls its ``register(server, config_path)``; nothing else lists them. A new group is
one new file here (a module whose name starts with ``_`` is skipped)."""
