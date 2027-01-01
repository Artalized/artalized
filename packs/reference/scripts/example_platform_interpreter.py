#!/usr/bin/env python3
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

"""Print the interpreter and platform package a script node runs with (REQ-PIPELINE-139).

The shebang names whatever ``python3`` is on the node's PATH; the pipeline's
``interpreter: platform`` replaces it with the engine's own interpreter, which is
the one that can import ``artalized_pipeline``.
"""

import sys
from pathlib import Path

import artalized_pipeline

print(f"interpreter={sys.executable} platform={Path(artalized_pipeline.__file__).parent}")
