Change into the requirement's worktree, confirm the branch matches the expected tag, and stash any
unrelated local changes under a uniquely tagged stash entry rather than the bare stash stack.

This fragment is referenced by more than one workflow and is therefore written once, under this
`shared/` directory, per the contract's rule on shared and cross-workflow fragments. Consumers
reference this path rather than carrying their own copy.
