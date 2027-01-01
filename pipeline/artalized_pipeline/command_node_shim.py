# Copyright 2026 Dennis Logghe
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""The shell shim a ``command:`` script node runs, as one owner.

Two independent paths need the identical input-decode and output-parse
convention: the engine's own ``command:`` node support
(:func:`runner._build_command_node_script`) and the projection generator's
emitted wrapper (``tools/generate_pipeline_from_manifest.py``). Each
previously carried its own verbatim copy, and each had independently grown
the same defect -- truncating any output value that was not a single shell
token to its first word. This module is the single definition both consume,
so the two cannot diverge again.

The parsed output lands in ``$ARTALIZED_OUTPUT_FILE``, the typed-output
channel the engine reads for every script node (REQ-PIPELINE-034 AC-004),
so the command's own stdout stays free for the ``outputs.<name>: "stdout"``
shorthand and for streaming. Outside the engine -- a wrapper run by hand,
with no output file provided -- the JSON is printed instead, so the shim
stays inspectable on its own.

The text here is shell and embedded Python, not Python this module executes.
It is kept as named constants rather than inline string literals at the two
call sites so a change to the convention is one edit with one place to review.
"""

import re
import shlex

#: Matches a bare shell identifier. An input key is interpolated into an
#: ``eval``-ed assignment, so anything else would be shell-executed: node
#: inputs are the untrusted boundary, and a key is refused rather than
#: sanitised.
SHELL_IDENTIFIER_PATTERN = r"^[A-Za-z_][A-Za-z0-9_]*$"

#: Decode the node's resolved inputs (a JSON object on stdin) into EXPORTED
#: shell variables, so the command and anything it shells out to both see
#: them. Plain assignments would be visible only to the shim's own shell.
#:
#: A non-scalar value is JSON-encoded rather than passed through Python's
#: ``str``, whose ``repr`` for a dict or list (``{'a': True}``) is not a wire
#: format any consumer can parse. A key that is not a bare identifier is
#: skipped and reported rather than ``eval``-ed.
INPUT_DECODE = (
    "eval \"$(python3 -c '\n"
    "import json, re, shlex, sys\n"
    "def shell_text(item):\n"
    "    if isinstance(item, bool):\n"
    '        return "true" if item else "false"\n'
    "    if isinstance(item, (dict, list)):\n"
    "        return json.dumps(item)\n"
    "    return str(item)\n"
    "stdin_text = sys.stdin.read()\n"
    "try:\n"
    "    inputs = json.loads(stdin_text) if stdin_text else {}\n"
    "except json.JSONDecodeError:\n"
    "    inputs = {}\n"
    "inputs = inputs if isinstance(inputs, dict) else {}\n"
    'identifier = re.compile(r"' + SHELL_IDENTIFIER_PATTERN + '")\n'
    "for input_key in inputs:\n"
    "    variable = str(input_key).upper()\n"
    "    if identifier.match(variable) is None:\n"
    '        print("# refused non-identifier input key " + repr(input_key), file=sys.stderr)\n'
    "    else:\n"
    '        print("export " + variable + "=" + shlex.quote(shell_text(inputs[input_key])))\n'
    "')\""
)

#: Parse a command's ``NAME=VALUE`` stdout lines into the node's output JSON.
#:
#: ``shlex.split`` undoes the shell quoting a well-behaved command applies to
#: each value. The rejoin matters: a properly quoted value splits to exactly
#: one token and is returned unchanged, while an unquoted multi-word value
#: (``NAME=hello world``) splits to several and must be put back together --
#: taking ``parts[0]`` silently truncated it to ``hello``.
#:
#: A newline cannot be written inside one shlex line, so a quoted value that
#: carries one spans several stdout lines (:func:`quoted_output_line` emits
#: exactly that). While a declared key's value has an unclosed quote, the
#: following lines are joined back onto it; a quote that never closes still
#: raises, so malformed output keeps failing the node rather than silently
#: swallowing the rest of stdout. Lines are split on ``\n`` only, so a value
#: carrying ``\r`` or another line separator is not cut apart.
#:
#: Only keys the command actually emitted are included. Defaulting an absent
#: declared key to ``""`` would manufacture the value and make every declared
#: output structurally present, so ``required:`` could never fail.
#:
#: A command may write the JSON object to ``$ARTALIZED_OUTPUT_FILE`` itself, as
#: a ``script:`` node does. What it wrote is kept, and a printed line wins over
#: a key written there. Text that is not JSON fails the node.
OUTPUT_PARSE_LINES = (
    "python3 -c '",
    "import json, os, shlex, sys",
    'wanted = sys.argv[1].split(",")',
    "pending = sys.argv[2].split(chr(10))",
    "pending.reverse()",
    "collected = {}",
    "def unquote(text):",
    "    while True:",
    "        try:",
    '            return " ".join(shlex.split(text))',
    "        except ValueError:",
    "            if not pending:",
    "                raise",
    "            text = text + chr(10) + pending.pop()",
    "while pending:",
    '    name, has_equals, text = pending.pop().partition("=")',
    "    if has_equals and name in wanted:",
    "        collected[name] = unquote(text)",
    "ordered = {}",
    "for name in wanted:",
    "    if name in collected:",
    "        ordered[name] = collected[name]",
    'target = os.environ.get("ARTALIZED_OUTPUT_FILE")',
    "if target and os.path.exists(target):",
    "    with open(target) as handle:",
    "        written = handle.read()",
    "    if written.strip():",
    "        ordered = {**json.loads(written), **ordered}",
    "document = json.dumps(ordered)",
    "if target:",
    '    with open(target, "w") as handle:',
    "        handle.write(document)",
    "else:",
    "    print(document)",
)


def output_parse_invocation(declared_outputs: tuple[str, ...]) -> str:
    """Return the closing argv line for :data:`OUTPUT_PARSE_LINES`.

    ``declared_outputs`` reaches the shell as one comma-joined argument.
    It is shell-quoted rather than interpolated bare: output names are
    validated identifiers today, but a quoting bug here would be a shell
    injection in every generated wrapper, and the quote costs nothing.
    """
    return f'\' {shlex.quote(",".join(declared_outputs))} "$emitted"'


def quoted_output_line(name: str, value_expression: str) -> str:
    """Return POSIX ``sh`` printing ``NAME=<value>`` with the value shell-quoted.

    ``value_expression`` is the shell word that expands to the value (e.g.
    ``"$NAME"``). The value is quoted with ``shlex.quote`` -- the exact
    inverse of the ``shlex.split`` in :data:`OUTPUT_PARSE_LINES` -- so any
    string, quotes, backslashes and newlines included, reaches the node's
    output unchanged. A raw ``printf 'NAME=%s'`` lost quotes and broke the
    parse on the first apostrophe or newline a real agent output carried
    (REQ-EXTENSION-078). ``python3`` is already required by
    :data:`INPUT_DECODE`, and quoting there rather than in ``sed`` keeps a
    trailing newline that command substitution would strip.
    """
    if not re.match(SHELL_IDENTIFIER_PATTERN, name):
        raise ValueError(f"output name {name!r} is not a shell identifier")
    program = 'import shlex, sys; print(sys.argv[1] + "=" + shlex.quote(sys.argv[2]))'
    return f"python3 -c '{program}' {name} {value_expression}"
