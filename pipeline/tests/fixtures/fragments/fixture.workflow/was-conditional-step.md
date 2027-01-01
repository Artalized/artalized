**Editor Opt-In Step**: Open the worktree in the configured editor before continuing.

VS Code users: `code "$(acme layout path worktree <TAG>)"` brings the worktree up in the editor.

This fragment was authored with a config-conditional region keyed on the `editor` setting. This
file is what that region resolves to for a workspace whose effective `editor` value is `"vscode"`
-- the matched branch's text survives with no `<!-- if: -->` / `<!-- elif: -->` / `<!-- else -->`
/ `<!-- fi -->` marker left in place, and the branches that did not match are gone entirely.
