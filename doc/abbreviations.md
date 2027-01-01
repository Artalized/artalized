# Abbreviations and Terminology

---

## Abbreviations

| Abbreviation | Full form |
|---|---|
| AC | Acceptance Criteria |
| API | Application Programming Interface |
| CLI | Command Line Interface |
| DAG | Directed Acyclic Graph |
| JSON | JavaScript Object Notation |
| PRD | Product Requirements Document |
| REQ | Requirement |
| TRD | Technical Requirements Document |
| UI | User Interface |
| WSJF | Weighted Shortest Job First |
| YAML | YAML Ain't Markup Language |

---

## Project Terminology

| Term | Definition |
|---|---|
| **Node** | One execution unit in a pipeline. A node has a name, a contract, and a corresponding workflow file. Replaces the term "stage". |
| **Contract** | The metadata file for a node. Lives at `.artalized/nodes/<name>/contract.json`. Declares the node's `input`, `output`, and optional `model` hint. Owned by Artalized (via the pack). |
| **Workflow** | The LLM instruction file that an AI tool executes at a node. Tool-specific path (e.g. `.claude/commands/<name>.md`). Owned by the framework, not Artalized. |
| **Pipeline** | A declarative YAML config defining the AI tool, the set of nodes, and their data connections (DAG). Lives at `.artalized/pipelines/<name>.yaml`. |
| **Pack** | Artalized's packaged knowledge of a specific framework. Bundled under `packs/<name>/` in the Artalized repo; deployed to target workspaces. Contains node contracts and pipeline configs. |
| **Prefab** | A reusable node definition shipped by a pack (`nodes/<name>/node.yaml`) or authored in the target workspace (`.artalized/nodes/`). A pipeline references it by name to instance it. |
| **Framework** | A pluggable set of workflows that implements agent logic for each pipeline node. Deployed independently from Artalized. |
| **Workspace** | A target project directory where Artalized has been deployed. Identified by the presence of a `.artalized/` folder. |
| **`.artalized/`** | The generated deployment folder in a target workspace. Contains node contracts (`nodes/`), pipeline configs (`pipelines/`), schemas (`schemas/`), operational scripts (`scripts/`), and the `VERSION` file. Never edited by hand. |
| **AI tool** | The CLI invoked by the pipeline engine to execute a workflow at a node (e.g. `claude`). Configured at the pipeline level, not per node. |
| **Watchdog** | A server-side trigger that monitors repository events (commits, PR activity) and spawns pipeline runs in response. |
| **Human-in-the-loop** | A pipeline pause point where a decision requires human input before execution can continue. Surfaced to the CLI or UI client by the Artalized server. |
