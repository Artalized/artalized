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

import asyncio
import logging
import socket
import uuid
from collections.abc import Callable
from datetime import datetime, timezone
from pathlib import Path

from artalized_pipeline.concurrency_key import ConcurrencyKeyRefusal
from artalized_pipeline.worktree_lock import WorktreeLockStore

from .api import WebSocketAPI
from .artalized_root import resolve_artalized_root
from .audit_patch_service import AuditPatchService
from .auth import GoogleTokenVerifier, SessionStore, TokenVerifier
from .auth_mode import DEFAULT_AUTH_MODE, AuthMode
from .deep_audit_service import DeepAuditService
from .generation_key_watcher import GenerationKeyWatcher
from .hitl import DEFAULT_POLL_INTERVAL, HitLPoller
from .owner import is_owner_caller
from .pack_key_scope import listing_resolution_scope
from .pack_resolution import pipeline_yaml_path, validate_personal_packs
from .projects import ProjectRegistry
from .registration_gate import is_registration_permitted
from .registration_policy import DEFAULT_REGISTRATION_POLICY, RegistrationPolicy
from .registry import PipelineRegistry
from .repair_integration import RepairIntegrationService
from .run_monitor import RunMonitorStore, canonicalize_timestamp
from .run_start_gate import RunStartGate, UpgradeInProgressError
from .runner import PipelineRunner
from .schedule_declaration import read_schedule_cron
from .scheduler import Scheduler
from .server_updates import ServerUpdates
from .state import AuditEvent, HitLItem
from .store import DEFAULT_DB_PATH, SQLiteStateStore
from .tunnel import TunnelState
from .workspace_deployer import SubprocessWorkspaceDeployer, WorkspaceDeployer

# Audit event type recorded once per process start, naming the active auth mode.
_AUTH_MODE_STARTUP_EVENT = "auth_mode.startup"

_logger = logging.getLogger(__name__)

_DEFAULT_HOST = "127.0.0.1"
_DEFAULT_PORT = 8765


class Server:
    """Artalized server — wires all components and manages their shared lifecycle."""

    def __init__(
        self,
        db_path: Path = DEFAULT_DB_PATH,
        host: str = _DEFAULT_HOST,
        port: int = _DEFAULT_PORT,
        hitl_interval: int = DEFAULT_POLL_INTERVAL,
        pipeline_fn: Callable[[str, str, str], None] | None = None,
        scheduler_poll_interval: int = 30,
        artalized_root: Path | None = None,
        deployer: WorkspaceDeployer | None = None,
        verifier: TokenVerifier | None = None,
        session_store: SessionStore | None = None,
        allowed_accounts: frozenset[str] | None = None,
        allowed_origins: frozenset[str] = frozenset(),
        owner_email: str | None = None,
        owner_subject: str | None = None,
        on_restart_requested: Callable[[], None] | None = None,
        no_auth: bool = False,
        auth_mode: AuthMode = DEFAULT_AUTH_MODE,
        registration_policy: RegistrationPolicy = DEFAULT_REGISTRATION_POLICY,
        registration_allowlist: frozenset[str] | None = None,
        dev_workspace_path: Path | None = None,
        trust_loopback: bool = True,
        tunnel_state: Callable[[], TunnelState] | None = None,
        watchdog_integration: bool = False,
        server_updates: ServerUpdates | None = None,
    ) -> None:
        self._host = host
        self._port = port
        self._auth_mode = auth_mode
        # Owner subject + registration policy are needed to re-validate each
        # persisted pipeline against the active policy at startup (AC-007).
        self._owner_subject = owner_subject
        self._registration_policy = registration_policy
        # Remote-access mode (REQ-PLATFORM-045): see `WebSocketAPI._trust_loopback`.
        # Threaded through to startup re-validation below so a pipeline
        # registered under loopback trust before remote-access mode was
        # enabled is re-quarantined consistently at the next startup.
        self._trust_loopback = trust_loopback
        self._registration_allowlist = registration_allowlist
        self._artalized_root = (
            artalized_root if artalized_root is not None else resolve_artalized_root()
        )

        self._store = SQLiteStateStore(db_path)
        # One gate for every run start; an upgrade closes it (REQ-PLATFORM-081).
        self._run_start_gate = (
            server_updates.run_start_gate if server_updates is not None else RunStartGate()
        )
        self._run_monitor = RunMonitorStore(db_path, start_gate=self._run_start_gate)
        self._registry = PipelineRegistry(self._store)
        self._project_registry = ProjectRegistry(self._store)
        self._worktree_lock_store = WorktreeLockStore(db_path)
        self._runner = PipelineRunner(
            self._registry,
            worktree_lock_store=self._worktree_lock_store,
            pipeline_fn=pipeline_fn,
            run_writer=self._run_monitor,
            # REQ-SERVER-017 AC-003: enable subprocess-death detection when a
            # real pipeline_fn is wired in (production uses subprocess_pipeline_fn).
            subprocess_mode=pipeline_fn is not None,
        )
        self._deployer: WorkspaceDeployer = (
            deployer
            if deployer is not None
            else SubprocessWorkspaceDeployer(artalized_root=self._artalized_root)
        )
        self._session_store: SessionStore = (
            session_store if session_store is not None else SessionStore(db_path)
        )
        self._verifier: TokenVerifier = verifier or GoogleTokenVerifier()
        # REQ-PIPELINE-152: a deep audit runs only once a person approved its plan; the
        # service has no run-terminal listener and no schedule.
        self._deep_audit = DeepAuditService(
            self._run_monitor, self._registry, self._runner, db_path
        )
        # REQ-PIPELINE-109: findings are patched only once a person approved the plan. The
        # integration service is built after the API, so it is looked up when a finding is offered.
        self._audit_patches = AuditPatchService(
            self._run_monitor,
            self._registry,
            self._runner,
            db_path,
            offer_finding=lambda finding: self._repair_integration.offer(finding),
            start_gate=self._run_start_gate,
        )
        self._api = WebSocketAPI(
            self._registry,
            self._store,
            self._runner,
            self._project_registry,
            self._deployer,
            self._run_monitor,
            artalized_root=self._artalized_root,
            verifier=self._verifier,
            session_store=self._session_store,
            on_register_schedule=self.register_schedule,
            on_unregister_schedule=self.unregister_schedule,
            allowed_accounts=allowed_accounts,
            allowed_origins=allowed_origins,
            owner_email=owner_email,
            owner_subject=owner_subject,
            on_restart_requested=on_restart_requested,
            no_auth=no_auth,
            auth_mode=auth_mode,
            registration_policy=registration_policy,
            registration_allowlist=registration_allowlist,
            dev_workspace_path=dev_workspace_path,
            trust_loopback=trust_loopback,
            tunnel_state=tunnel_state,
            worktree_lock_store=self._worktree_lock_store,
            server_updates=server_updates,
            deep_audit_service=self._deep_audit,
            audit_patch_service=self._audit_patches,
        )
        self._runner.set_worktree_lock_listener(self._api.notify_worktree_lock_change)
        self._generation_key_watcher = GenerationKeyWatcher()
        # REQ-PIPELINE-123: a proven watchdog repair starts its integration pipeline once the
        # recovering run has ended, when the operator enabled `watchdog_integration`.
        self._repair_integration = RepairIntegrationService(
            self._run_monitor,
            self._registry,
            self._runner,
            db_path,
            enabled=watchdog_integration,
            on_integration_changed=self._api.notify_repair_integration_change,
            start_gate=self._run_start_gate,
        )
        self._runner.add_run_terminal_listener(self._repair_integration.on_run_terminal)
        self._poller = HitLPoller(
            self._store,
            interval_seconds=hitl_interval,
            on_items=self._on_hitl_items,
        )
        self._scheduler = Scheduler(
            poll_interval=scheduler_poll_interval,
            on_trigger=self._on_schedule_trigger,
        )

    async def start(self, pre_bound_socket: socket.socket | None = None) -> None:
        # Before the first listing: from here on the remembered generated-pack keys are
        # invalidated by file events instead of re-checked on every request.
        self._generation_key_watcher.start()
        self._store.open()
        # REQ-SERVER-040: the home project is always listed; its workspace
        # directory is created lazily on first use, never here.
        await asyncio.to_thread(self._project_registry.ensure_home_project, self._owner_subject)
        # REQ-PACK-022: refuse to serve with a personal pack source that a project's
        # writable sandbox bind could reach, before any socket is bound. Raises
        # `PackResolutionError`, which the process entry point turns into an exit.
        await asyncio.to_thread(self._validate_personal_pack_source)
        # Record the active AI-tool credential mode as a startup audit event so it
        # is accessible via the audit trail (`artalized audit`). The event is the
        # machine-readable counterpart of the operator-visible startup banner.
        await asyncio.to_thread(self._record_auth_mode_audit_event)
        # Open session store and prune expired sessions (AC-006).
        await asyncio.to_thread(self._session_store.open)
        await asyncio.to_thread(self._session_store.prune_expired)
        # REQ-SERVER-016 AC-008: any runs / node_runs rows left non-terminal
        # by a previous server lifetime are transitioned to `failed` with
        # failure_reason='server_restart' before the WebSocket API opens, so
        # the first poll-loop pass surfaces the recovery transitions to any
        # subscriber that connects after restart.
        await asyncio.to_thread(self._run_monitor.recover_orphaned_runs)
        await asyncio.to_thread(self._run_monitor.prune_history_to_cap)
        # REQ-SERVER-017 AC-001: extend the same sweep to the pipelines table
        # so the registry-side status converges with the runs-side recovery.
        # Without this, the available-tile "currently running" indicator
        # disagrees with the empty running-pipelines list because the registry
        # is stuck at running while the runs were just transitioned to failed.
        await asyncio.to_thread(self._store.recover_orphaned_pipelines)
        # REQ-SERVER-027 AC-007: re-validate every persisted pipeline against the
        # active registration policy BEFORE the API opens, so a not-yet-quarantined
        # record cannot be triggered in the gap. Runs before the poll loop and the
        # auto-start reactivation below, both of which honour the quarantine flag.
        await asyncio.to_thread(self._revalidate_registrations)
        await self._api.start(self._host, self._port, pre_bound_socket=pre_bound_socket)
        await self._poller.start()
        # The scheduler holds its entries in memory, so every live pipeline's YAML-declared
        # schedule is registered again on each start; the YAML is the single source.
        await self._register_declared_schedules()
        await self._scheduler.start()
        # REQ-PIPELINE-015 AC-005: persisted pipelines whose YAML declares
        # auto_start: true must re-activate after a server restart, with no
        # manual trigger. We re-read the YAML from disk because that file is
        # the source of truth for auto_start (TRD: single source of truth);
        # the DB persists only the registration record.
        await self._reactivate_auto_start_pipelines()
        # REQ-PIPELINE-152: pick up the deep audits a previous lifetime left running.
        await self._deep_audit.resume()
        # REQ-PIPELINE-123: settle claims a previous lifetime left half-done, then re-offer
        # terminal runs whose proven repair was never offered.
        await self._repair_integration.resume()
        # REQ-PIPELINE-109: after the claims were settled, because resuming offers findings and a
        # claim made meanwhile would be taken for one a previous lifetime left half-done.
        await self._audit_patches.resume()

    def _validate_personal_pack_source(self) -> None:
        """Refuse a personal pack source inside any registered project's workspace.

        The home project is registered by `ensure_home_project` just before this
        runs, so one listing covers every workspace a sandbox can write to.
        """
        workspace_roots = tuple(
            Path(project.workspace_path) for project in self._project_registry.list()
        )
        validate_personal_packs(workspace_roots)

    def _record_auth_mode_audit_event(self) -> None:
        """Persist a single audit event naming the active auth mode at startup."""
        event = AuditEvent(
            id=str(uuid.uuid4()),
            event_type=_AUTH_MODE_STARTUP_EVENT,
            timestamp=canonicalize_timestamp(datetime.now(timezone.utc)),
            caller_identity=None,
            client_kind="server",
            source_endpoint=None,
            code=self._auth_mode.value,
            node_id=None,
            requested_resource=None,
        )
        self._store.save_audit_event(event)

    def _revalidate_registrations(self) -> None:
        """Re-validate each persisted pipeline against the active registration policy.

        Replays the registration decision using the identity captured on the
        record (there is no live connection at startup) and sets the quarantine
        flag accordingly. The flag is recomputed in both directions and only
        written when it changes: tightening the policy quarantines a now-disallowed
        pipeline, and the owner re-authorizes by editing the policy/allowlist and
        restarting, which clears it. A quarantined pipeline is retained and refused
        execution — never destroyed or silently grandfathered (AC-007).
        """
        for record in self._store.list_pipelines():
            # A record with no captured registrant identity was registered
            # programmatically by the server itself (dev-workspace / demo
            # auto-registration), never by an external caller — the registration
            # gate always stamps an identity (at minimum the connection locality)
            # on externally-registered records. Treat it as owner-trust and never
            # quarantine it, clearing any stale flag.
            has_identity = (
                record.registrant_subject is not None
                or record.registrant_email is not None
                or record.registrant_via_localhost
            )
            if not has_identity:
                if record.quarantined:
                    self._registry.set_quarantined(record.id, False)
                continue
            # `registrant_via_localhost` is the raw fact captured at
            # registration time; gating it by the *current* trust_loopback
            # replays the trust decision under today's mode, not the mode in
            # effect when the record was written. A pipeline registered under
            # loopback trust before remote-access mode was enabled is
            # therefore re-quarantined on the very next startup, rather than
            # grandfathered in.
            is_owner = is_owner_caller(
                is_localhost=record.registrant_via_localhost and self._trust_loopback,
                session_user_sub=record.registrant_subject,
                owner_subject=self._owner_subject,
            )
            permitted = is_registration_permitted(
                policy=self._registration_policy,
                is_owner=is_owner,
                caller_email=record.registrant_email,
                registration_allowlist=self._registration_allowlist,
            )
            if record.quarantined != (not permitted):
                self._registry.set_quarantined(record.id, not permitted)

    async def _register_declared_schedules(self) -> None:
        """Register the cron schedule each live, permitted pipeline declares in its YAML.

        A pipeline whose declaration is malformed is skipped and reported rather than allowed to
        stop the server: it was valid when registered, so the YAML was edited since, and the
        pipeline is refused again (with the reason) the next time it is registered or started.
        """
        records = await asyncio.to_thread(self._registry.list)
        with listing_resolution_scope():
            for record in records:
                # A quarantined pipeline is refused execution by every trigger path.
                if record.quarantined:
                    continue
                yaml_path = await asyncio.to_thread(
                    pipeline_yaml_path, record.workspace_path, record.pipeline_config
                )
                try:
                    cron = await asyncio.to_thread(read_schedule_cron, yaml_path)
                except ValueError as exc:
                    _logger.warning(
                        "pipeline %s (%s) is left unscheduled: %s",
                        record.id,
                        record.pipeline_config,
                        exc,
                    )
                    continue
                if cron is not None:
                    self.register_schedule(record.id, cron)

    async def _reactivate_auto_start_pipelines(self) -> None:
        records = await asyncio.to_thread(self._registry.list)
        with listing_resolution_scope():
            for record in records:
                # A quarantined pipeline is refused execution by every trigger path.
                if record.quarantined:
                    continue
                yaml_path = await asyncio.to_thread(
                    pipeline_yaml_path, record.workspace_path, record.pipeline_config
                )
                await self._api.auto_start_if_declared(record, yaml_path)

    def has_running_pipelines(self) -> bool:
        """Whether any run is active, so a restart that would interrupt it must wait."""
        return self._api.has_active_runs()

    def upgrade_in_progress(self) -> bool:
        """Whether a supervisor upgrades this server now, which restarts it by itself."""
        return self._run_start_gate.refusal() is not None

    def accept_local_credential(self, credential: str) -> None:
        """Let a program on this computer that presents *credential* in as the owner."""
        self._api.local_credential = credential

    async def stop(self) -> None:
        await asyncio.to_thread(self._generation_key_watcher.stop)
        await self._scheduler.stop()
        await self._poller.stop()
        await self._api.stop()
        self._session_store.close()
        self._store.close()

    def register_schedule(
        self,
        pipeline_id: str,
        cron: str,
    ) -> None:
        """Register a pipeline for scheduled execution."""
        self._scheduler.register(pipeline_id, cron)

    def unregister_schedule(self, pipeline_id: str) -> None:
        """Drop a pipeline's schedule so a retired registration stops firing."""
        self._scheduler.unregister(pipeline_id)

    async def _on_schedule_trigger(self, pipeline_id: str) -> None:
        """Called by the scheduler when a cron expression matches."""
        try:
            record = await asyncio.to_thread(self._registry.get, pipeline_id)
        except Exception:
            # Pipeline gone between schedule registration and fire; nothing to do.
            return
        # A quarantined pipeline is refused execution by every trigger path, and
        # a retired one is no longer registered at all.
        if record.quarantined or record.retired:
            return
        if await self._api.run_start_refusal(record) is not None:
            return
        try:
            run_id = await asyncio.to_thread(
                self._run_monitor.activate_for_trigger,
                pipeline_id=pipeline_id,
                workspace_path=record.workspace_path,
                pipeline_config=record.pipeline_config,
                trigger_source="scheduler",
            )
        except (ConcurrencyKeyRefusal, UpgradeInProgressError) as refusal:
            _logger.warning(
                "scheduled tick of pipeline %s started no run: %s", pipeline_id, refusal
            )
            return
        if run_id is not None:
            asyncio.create_task(self._runner.run(pipeline_id, run_id=run_id))

    async def _on_hitl_items(self, items: list[HitLItem]) -> None:
        for item in items:
            # Resolve the *short ID* (author-facing alias from the YAML key,
            # written to `node_runs.short_id` for REQ-PIPELINE-029 nodes).
            # The `runs.dag` snapshot keys nodes by short ID, so this is the
            # identifier the UI uses to look up pending items. Using
            # `get_node_id_for_node_run` here returned the engine storage
            # key (the UUID sibling), which never matched the snapshot — see
            # REQ-UI-044 FB-001.
            short_id = (
                await asyncio.to_thread(
                    self._run_monitor.get_short_id_for_node_run, item.node_run_id
                )
                if item.node_run_id
                else None
            )
            # REQ-PIPELINE-030 AC-010 / bug-022: `hitl.pending` is broadcast for
            # EVERY pending item of the run, including one raised by a node
            # inside a subpipeline, and it is keyed by DAG node id — which may
            # legitimately appear on both sides of the boundary. It is the third
            # node-id-addressed push channel, so it carries the same
            # `variable_scope` tag `node_run_state_changed` and
            # `node.output_chunk` already do; without it a node-id-keyed
            # consumer has no way to reject the other side of a collision
            # before it has resolved its own node run.
            variable_scope = (
                await asyncio.to_thread(
                    self._run_monitor.get_variable_scope_for_node_run, item.node_run_id
                )
                if item.node_run_id
                else None
            )
            await self._api.broadcast(
                {
                    "type": "hitl.pending",
                    "run_id": item.run_id,
                    "node_id": short_id,
                    "short_id": short_id,
                    "node_run_id": item.node_run_id,
                    "node_label": item.node_label,
                    "turn_index": item.turn_index,
                    "created_at": item.created_at,
                    "variable_scope": variable_scope,
                }
            )
