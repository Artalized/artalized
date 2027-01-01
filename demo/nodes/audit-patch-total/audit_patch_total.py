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

"""Print the total of the comma-separated amounts the node receives.

It leaves the last amount out on purpose: this is the defect the audit-patch demo finds and patches
(audit-demo-correctness, the marker the mock auditor places its finding by). The patched file is in
packs/artalized/mock-workflows/audit-patch-author.yaml.
"""

import json
import os

with open(os.environ["ARTALIZED_INPUT_FILE"], encoding="utf-8") as handle:
    inputs = json.load(handle)

amounts = [int(amount) for amount in inputs["amounts"].split(",")]
print(sum(amounts[:-1]))
