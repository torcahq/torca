# The merger moved

The merger (deciding what is safe to merge, testing the integration branch, fixing it when it is red) is no longer
part of torca. It lives in the repository `torca-merger`, with its own tables, commands and settings.

torca keeps the landing watch ([landing.md](landing.md)): it still sees that a pull request was merged or closed,
marks the ticket, starts the tickets that waited for it and rebuilds after a conflict.

Old `[merger]` settings in a file are ignored with a warning; old `merger.*` events stay readable (`torca events`).
Tables of the merger stay in the store and in `torca backup`. See [upgrade.md](upgrade.md#the-merger-left-torca).
