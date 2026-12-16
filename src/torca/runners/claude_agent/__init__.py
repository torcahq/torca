"""The ``claude_agent`` runner: Claude through the Claude Agent SDK in a torca-owned child process.

``runner.py`` (the plug-in, :class:`~torca.runners.claude_agent.runner.ClaudeAgentRunner`) never
imports the SDK; ``child.py`` does, in the child process started through ``ProcessHost``. See
``docs/agent-sdk-notes.md`` for the SDK behaviour this package is written against.
"""
