**Plain Step**: Read the upstream input and produce a single summary line describing what changed.
This fragment never carried a config conditional or an include marker, so its resolved form is
identical to its authored form. Use it as the baseline case in any test that needs one fragment
guaranteed to require no resolution work at all.
