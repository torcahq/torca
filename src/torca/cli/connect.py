"""``torca connect``: connect torca to outside services."""

import sys
import webbrowser
from typing import Annotated

import typer

from torca.cli.common import CliOptions, emit_json, options
from torca.control import connect as control
from torca.redact import redact

app = typer.Typer(help="Connect torca to outside services.", no_args_is_help=True)


def _read_token(from_stdin: bool) -> str:
    if from_stdin:
        try:
            return typer.get_text_stream("stdin").read()
        except UnicodeDecodeError:
            # The decode error would quote the input.
            raise typer.BadParameter("standard input is not UTF-8 text") from None
    if not sys.stdin.isatty():
        raise typer.BadParameter(
            "standard input is not a terminal; pass --token-stdin to read the token from it",
            param_hint="--token-stdin",
        )
    token: str = typer.prompt(
        "GitHub token", hide_input=True, default="", show_default=False, err=True
    )
    return token


@app.command()
def github(
    ctx: typer.Context,
    name: Annotated[str, typer.Option(help="Name of the \\[publishers.<name>] table.")] = "gh",
    token_stdin: Annotated[
        bool, typer.Option("--token-stdin", help="Read the token from standard input.")
    ] = False,
    api_url: Annotated[
        str | None,
        typer.Option("--api-url", metavar="URL", help="API address of a GitHub Enterprise server."),
    ] = None,
    repo: Annotated[
        list[str] | None,
        typer.Option("--repo", metavar="OWNER/NAME", help="A repository to check; repeatable."),
    ] = None,
    force: Annotated[
        bool,
        typer.Option(
            "--force", help="Replace the stored token; an existing table is left as it is."
        ),
    ] = False,
    keyring: Annotated[
        bool,
        typer.Option("--keyring", help="Store the token in the OS keyring, not in a file."),
    ] = False,
    no_worker_token: Annotated[
        bool,
        typer.Option(
            "--no-worker-token",
            help="Do not add the token to this machine's host.toml \\[secrets].",
        ),
    ] = False,
    json_output: Annotated[bool, typer.Option("--json", help="Print the result as JSON.")] = False,
    use_app: Annotated[
        bool,
        typer.Option("--app", help="Create a GitHub App (manifest flow) instead of a token."),
    ] = False,
    app_name: Annotated[
        str | None,
        typer.Option("--app-name", metavar="NAME", help="--app: the app's name on GitHub."),
    ] = None,
    org: Annotated[
        str | None,
        typer.Option("--org", metavar="ORG", help="--app: create the app in this organization."),
    ] = None,
    code: Annotated[
        str | None,
        typer.Option("--code", metavar="CODE", help="--app: the code GitHub gave; no browser."),
    ] = None,
    port: Annotated[
        int, typer.Option("--port", help="--app: local port for GitHub's answer (0: any).")
    ] = 0,
    no_browser: Annotated[
        bool, typer.Option("--no-browser", help="--app: print the address, do not open it.")
    ] = False,
) -> None:
    """Store a GitHub token or create a GitHub App for the Bridge; add it to torca.toml."""
    chosen = options(ctx)
    if use_app:
        if token_stdin or keyring or repo:
            raise typer.BadParameter("--app takes no --token-stdin, --keyring or --repo")
        _github_app(
            chosen,
            name=name,
            api_url=api_url,
            force=force,
            json_output=json_output or chosen.json_output,
            app_name=app_name or f"torca-{name}",
            org=org,
            code=code,
            port=port,
            open_browser=not no_browser,
        )
        return
    token = _read_token(token_stdin)
    try:
        view = control.connect_github(
            token,
            config_path=chosen.config,
            name=name,
            api_url=api_url,
            repos=repo or (),
            force=force,
            keyring=keyring,
            worker_token=not no_worker_token,
            host_config_path=chosen.host_config,
        )
    except control.InvalidInput as error:
        raise typer.BadParameter(str(error)) from None
    except OSError as error:
        typer.echo(redact(f"error: cannot write the connection: {error}"), err=True)
        raise typer.Exit(1) from None
    if json_output or chosen.json_output:
        emit_json(view)
        return
    for warning in view.warnings:
        typer.echo(f"warning: {warning}", err=True)
    if chosen.quiet:
        return
    typer.echo(f"connected {view.name}: token stored in {view.secret_path}")
    if view.checked_repos:
        typer.echo(f"checked: {', '.join(view.checked_repos)}")
    else:
        typer.echo(
            "not checked: what the token may do. It needs Contents and Pull requests, read and "
            "write; `torca connect github --force --repo OWNER/NAME` checks a repository"
        )
    if view.worker == "added":
        typer.echo(
            f"worker of this machine: the same token is in {view.worker_host_config} [secrets]"
        )
    elif view.worker_note:
        typer.echo(view.worker_note)
    typer.echo(
        'next: torca ticket add "TITLE" --repo OWNER/NAME (as it is when this is the only '
        f"publisher; else add --publisher {view.name})"
    )


def _github_app(
    chosen: CliOptions,
    *,
    name: str,
    api_url: str | None,
    force: bool,
    json_output: bool,
    app_name: str,
    org: str | None,
    code: str | None,
    port: int,
    open_browser: bool,
) -> None:
    def receive_code() -> str:
        if code is not None:
            return code
        callback = control.ManifestCallback(app_name, api_url=api_url, org=org, port=port)
        typer.echo(
            f"open {callback.url} in a browser and confirm on GitHub (on a remote machine,\n"
            f"forward the port first: ssh -L {callback.port}:127.0.0.1:{callback.port} ...).\n"
            "If the answer does not arrive, run again with --code CODE: the code is in the\n"
            "address GitHub sent the browser to; it works once, for one hour.",
            err=True,
        )
        if open_browser:
            webbrowser.open(callback.url)
        return callback.wait()

    try:
        view = control.connect_github_app(
            receive_code, config_path=chosen.config, name=name, api_url=api_url, force=force
        )
    except control.InvalidInput as error:
        raise typer.BadParameter(str(error)) from None
    except OSError as error:
        typer.echo(redact(f"error: cannot write the connection: {error}"), err=True)
        raise typer.Exit(1) from None
    if json_output:
        emit_json(view)
        return
    for warning in view.warnings:
        typer.echo(f"warning: {warning}", err=True)
    if chosen.quiet:
        return
    typer.echo(
        f"connected {view.name}: GitHub App {view.slug} (id {view.app_id}), "
        f"key stored in {view.secret_path}"
    )
    typer.echo(f"now install the app and pick the repositories: {view.install_url}")
