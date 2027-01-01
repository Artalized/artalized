**Bootstrap Step**: Prepare the local workspace before the rest of this workflow runs.

Change into the requirement's worktree, confirm the branch matches the expected tag, and stash any
unrelated local changes under a uniquely tagged stash entry rather than the bare stash stack.

This fragment was authored with a nested `<!-- acme:shared.bootstrap-local -->` include
marker. This file is what that site resolves to: the referenced fragment's own resolved text
(`shared/shared-bootstrap.md` in this tree) folded in at the marker's position, with no
`<!-- acme:... -->` marker surviving anywhere in the file.
