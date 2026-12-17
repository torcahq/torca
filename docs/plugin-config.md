# Plug-in config

A notifier or publisher plug-in can own the keys of its config table. torca checks only `type` (and, for a
publisher, `token`, `read_token` and `api_url`); every other key of the table goes to the plug-in, which validates it
with its own model. So a new plug-in adds a module and does not edit `torca.config.schema`.

## Registering a plug-in

The plug-in tables of runners, publishers and notifiers are discovered when `torca.plugins` is imported. torca reads (without importing) every module
of `torca.runners`, `torca.publishers` and `torca.notifiers`, sub-packages included, and lists each top-level class
that sets `PLUGIN_NAME` under that name:

```python
class PagerNotifier:
    PLUGIN_NAME = "pager"
```

The class is imported only when a config or a flow uses the type. Two classes with the same `PLUGIN_NAME` in one kind
stop torca with `DuplicatePluginError`, naming both. `PLUGIN_NAME` belongs in the class body: a module that sets it at
module level stops torca with `PluginLoadError` ("set PLUGIN_NAME inside the plug-in class"). The `fake` types used by tests stay registered by hand in
`torca.plugins`.

## Declaring `Config`

A plug-in class may define a nested pydantic model named `Config`. Forbid extra keys, so that a typo is an error, and
use strict types, as torca's own tables do:

```python
from pydantic import BaseModel, ConfigDict

from torca.plugins import CheckResult, Notification


class PagerNotifier:
    PLUGIN_NAME = "pager"

    class Config(BaseModel):
        model_config = ConfigDict(extra="forbid", strict=True, hide_input_in_errors=True)

        url: str
        token: str = ""
        """A secret reference (`env:NAME` or `file:PATH`), never the secret itself."""

    def __init__(self, config: Config) -> None:
        self._config = config

    def send(self, n: Notification) -> bool: ...

    def healthcheck(self) -> CheckResult: ...
```

`torca.plugins.config_model("notifier", "pager")` returns the model, or `None` when the class has none. A notifier with
a `Config` is built as `cls(config=<validated Config>)`; one without is built as `cls()` and its table may hold no key
but `type`. Publishers declare `Config` the same way; of the built-in ones, `github` does ([forges.md](forges.md)). Runners keep their own
`ConfigModel` and `[runners.<r>]` keys (see `configuration.md`).

## Example channel table

```toml
[notify.channels.ops]
type = "command"
argv = ["notify-send", "torca: {title}"]

[notify.channels.pager]
type = "pager"
url = "http://127.0.0.1:4210/notify"
token = "env:PAGER_TOKEN"
```

`argv` belongs to `CommandNotifier.Config`, which also requires it to be non-empty.

## How errors look

Errors from a plug-in's `Config` carry the key's full path, like every other config error:

```text
invalid configuration torca.toml
notify.channels.pager.colour: unknown key
notify.channels.pager.url: required key is missing
notify.channels.ops: a "command" channel needs argv
```

An unknown `type` names the types that exist:

```text
notify.channels.ops: unknown notifier type 'pagr'; available: command, fake, pager, stdout
```

`argv` on a channel that is not `command` keeps its own message: `argv is only for a "command" channel`.
