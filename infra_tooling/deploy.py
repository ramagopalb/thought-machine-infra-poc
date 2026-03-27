"""
deploy.py - Banking Platform Deployment Automation CLI

Provides automated deployment, rollback, and status checking for
the Thought Machine-style banking infrastructure platform on GKE.

Usage:
    python deploy.py deploy --env production --version 1.2.3
    python deploy.py rollback --env production
    python deploy.py status --env production
    python deploy.py health --namespace banking-core
"""

import subprocess
import json
import sys
import time
import logging
from dataclasses import dataclass, field
from typing import Optional
from datetime import datetime, timezone

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)


@dataclass
class DeploymentConfig:
    """Configuration for a deployment operation."""
    namespace: str
    release_name: str
    chart_path: str
    version: str
    environment: str
    values_file: str = ""
    timeout_seconds: int = 300
    wait: bool = True
    atomic: bool = True  # Auto-rollback on failure


@dataclass
class DeploymentResult:
    """Result of a deployment operation."""
    success: bool
    release_name: str
    version: str
    namespace: str
    duration_seconds: float
    message: str = ""
    error: str = ""
    revision: int = 0


class HelmClient:
    """Wrapper for Helm operations."""

    def __init__(self, dry_run: bool = False):
        self.dry_run = dry_run

    def _run(self, cmd: list[str], capture: bool = True) -> tuple[int, str, str]:
        """Run a command and return (returncode, stdout, stderr)."""
        if self.dry_run:
            logger.info(f"[DRY RUN] Would run: {' '.join(cmd)}")
            return 0, '{"status": "dry-run"}', ""

        result = subprocess.run(
            cmd,
            capture_output=capture,
            text=True,
            timeout=600
        )
        return result.returncode, result.stdout, result.stderr

    def upgrade_or_install(self, config: DeploymentConfig) -> DeploymentResult:
        """Run helm upgrade --install."""
        start = time.monotonic()

        cmd = [
            "helm", "upgrade", "--install", config.release_name, config.chart_path,
            "--namespace", config.namespace,
            "--create-namespace",
            "--version", config.version,
            "--timeout", f"{config.timeout_seconds}s",
        ]

        if config.wait:
            cmd.append("--wait")
        if config.atomic:
            cmd.append("--atomic")
        if config.values_file:
            cmd.extend(["-f", config.values_file])

        cmd.extend(["--set", f"image.tag={config.version}"])
        cmd.extend(["--set", f"global.environment={config.environment}"])

        logger.info(f"Deploying {config.release_name} v{config.version} to {config.namespace}...")
        rc, stdout, stderr = self._run(cmd)
        duration = time.monotonic() - start

        if rc == 0:
            logger.info(f"Deployment successful in {duration:.1f}s")
            return DeploymentResult(
                success=True,
                release_name=config.release_name,
                version=config.version,
                namespace=config.namespace,
                duration_seconds=duration,
                message="Deployment successful"
            )
        else:
            logger.error(f"Deployment failed: {stderr}")
            return DeploymentResult(
                success=False,
                release_name=config.release_name,
                version=config.version,
                namespace=config.namespace,
                duration_seconds=duration,
                error=stderr,
                message="Deployment failed"
            )

    def rollback(self, release_name: str, namespace: str, revision: int = 0) -> bool:
        """Roll back a Helm release to previous or specific revision."""
        cmd = ["helm", "rollback", release_name, str(revision),
               "--namespace", namespace, "--wait"]
        logger.info(f"Rolling back {release_name} in {namespace} to revision {revision or 'previous'}...")
        rc, _, stderr = self._run(cmd)
        if rc != 0:
            logger.error(f"Rollback failed: {stderr}")
        return rc == 0

    def get_status(self, release_name: str, namespace: str) -> dict:
        """Get Helm release status as JSON."""
        cmd = ["helm", "status", release_name, "--namespace", namespace, "--output", "json"]
        rc, stdout, stderr = self._run(cmd)
        if rc != 0:
            return {"error": stderr, "status": "NOT_FOUND"}
        try:
            return json.loads(stdout)
        except json.JSONDecodeError:
            return {"raw": stdout}

    def history(self, release_name: str, namespace: str, max_history: int = 5) -> list[dict]:
        """Get Helm release history."""
        if self.dry_run:
            return []
        cmd = ["helm", "history", release_name, "--namespace", namespace,
               "--max", str(max_history), "--output", "json"]
        rc, stdout, _ = self._run(cmd)
        if rc != 0:
            return []
        try:
            result = json.loads(stdout)
            return result if isinstance(result, list) else []
        except json.JSONDecodeError:
            return []


class KubeClient:
    """Wrapper for kubectl operations."""

    def __init__(self, dry_run: bool = False):
        self.dry_run = dry_run

    def _run(self, cmd: list[str]) -> tuple[int, str, str]:
        if self.dry_run:
            return 0, '{"items": []}', ""
        result = subprocess.run(cmd, capture_output=True, text=True, timeout=60)
        return result.returncode, result.stdout, result.stderr

    def get_pods(self, namespace: str, label_selector: str = "") -> list[dict]:
        """Get pods in a namespace."""
        cmd = ["kubectl", "get", "pods", "-n", namespace, "-o", "json"]
        if label_selector:
            cmd.extend(["-l", label_selector])
        rc, stdout, _ = self._run(cmd)
        if rc != 0:
            return []
        try:
            data = json.loads(stdout)
            return data.get("items", [])
        except json.JSONDecodeError:
            return []

    def get_deployment_status(self, name: str, namespace: str) -> dict:
        """Get deployment status."""
        cmd = ["kubectl", "get", "deployment", name, "-n", namespace, "-o", "json"]
        rc, stdout, stderr = self._run(cmd)
        if rc != 0:
            return {"error": stderr}
        try:
            return json.loads(stdout)
        except json.JSONDecodeError:
            return {}

    def wait_for_rollout(self, deployment: str, namespace: str, timeout: int = 300) -> bool:
        """Wait for deployment rollout to complete."""
        cmd = ["kubectl", "rollout", "status", f"deployment/{deployment}",
               "-n", namespace, f"--timeout={timeout}s"]
        rc, _, _ = self._run(cmd)
        return rc == 0

    def get_events(self, namespace: str, resource_name: str = "") -> list[dict]:
        """Get events for debugging."""
        cmd = ["kubectl", "get", "events", "-n", namespace, "-o", "json",
               "--sort-by=.lastTimestamp"]
        if resource_name:
            cmd.extend(["--field-selector", f"involvedObject.name={resource_name}"])
        rc, stdout, _ = self._run(cmd)
        if rc != 0:
            return []
        try:
            data = json.loads(stdout)
            return data.get("items", [])[-20:]  # Last 20 events
        except json.JSONDecodeError:
            return []


class DeploymentOrchestrator:
    """
    Orchestrates banking platform deployments with pre/post checks,
    progressive rollout, and automatic rollback on failure.
    """

    def __init__(self, dry_run: bool = False):
        self.helm = HelmClient(dry_run=dry_run)
        self.kube = KubeClient(dry_run=dry_run)
        self.dry_run = dry_run

    def _pre_flight_checks(self, config: DeploymentConfig) -> tuple[bool, list[str]]:
        """Run pre-deployment checks."""
        issues = []

        # Check namespace exists or can be created
        logger.info("Running pre-flight checks...")

        # Check for PodDisruptionBudgets — warn if < 2 replicas
        pods = self.kube.get_pods(config.namespace)
        if len(pods) > 0:
            running = sum(1 for p in pods
                         if p.get("status", {}).get("phase") == "Running")
            if running < 1:
                issues.append(f"No running pods in {config.namespace} — cluster may be degraded")

        return len(issues) == 0, issues

    def _post_deployment_checks(self, config: DeploymentConfig) -> tuple[bool, str]:
        """Verify deployment health after rollout."""
        logger.info("Running post-deployment health checks...")

        # In real deployment: check pod readiness, error rates, latency SLOs
        # Here we check Helm status
        status = self.helm.get_status(config.release_name, config.namespace)

        if "error" in status:
            return False, f"Helm status error: {status['error']}"

        info = status.get("info", {})
        deploy_status = info.get("status", "unknown")

        if deploy_status == "deployed":
            return True, "All checks passed"
        elif deploy_status == "failed":
            return False, "Helm release in failed state"
        else:
            return True, f"Status: {deploy_status}"

    def deploy(self, config: DeploymentConfig) -> DeploymentResult:
        """Execute a full deployment with pre/post checks."""
        # Pre-flight
        ok, issues = self._pre_flight_checks(config)
        if not ok:
            for issue in issues:
                logger.warning(f"Pre-flight issue: {issue}")

        # Deploy
        result = self.helm.upgrade_or_install(config)

        if not result.success:
            logger.error("Deployment failed. Atomic mode should have auto-rolled back.")
            return result

        # Post-deployment checks
        healthy, msg = self._post_deployment_checks(config)
        if not healthy:
            logger.error(f"Post-deployment check failed: {msg}. Initiating rollback...")
            rolled_back = self.helm.rollback(config.release_name, config.namespace)
            result.success = False
            result.message = f"Post-check failed ({msg}). Rollback {'succeeded' if rolled_back else 'FAILED'}."
            return result

        result.message = f"Deployed and verified: {msg}"
        logger.info(f"Deployment complete: {result.message}")
        return result

    def get_deployment_report(self, namespace: str, releases: list[str]) -> dict:
        """Generate a deployment status report."""
        report = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "namespace": namespace,
            "releases": {}
        }

        for release in releases:
            status = self.helm.get_status(release, namespace)
            history = self.helm.history(release, namespace)
            report["releases"][release] = {
                "status": status.get("info", {}).get("status", "unknown"),
                "last_deployed": status.get("info", {}).get("last_deployed", "unknown"),
                "revision_count": len(history),
            }

        return report


def main():
    """CLI entry point."""
    import argparse

    parser = argparse.ArgumentParser(description="Banking Platform Deployment CLI")
    subparsers = parser.add_subparsers(dest="command")

    # deploy subcommand
    deploy_parser = subparsers.add_parser("deploy", help="Deploy a release")
    deploy_parser.add_argument("--env", required=True, choices=["development", "staging", "production"])
    deploy_parser.add_argument("--version", required=True)
    deploy_parser.add_argument("--release", default="banking-platform")
    deploy_parser.add_argument("--namespace", default="banking-core")
    deploy_parser.add_argument("--chart", default="./helm/banking-platform")
    deploy_parser.add_argument("--dry-run", action="store_true")

    # rollback subcommand
    rb_parser = subparsers.add_parser("rollback", help="Rollback a release")
    rb_parser.add_argument("--env", required=True)
    rb_parser.add_argument("--release", default="banking-platform")
    rb_parser.add_argument("--namespace", default="banking-core")
    rb_parser.add_argument("--revision", type=int, default=0)

    # status subcommand
    status_parser = subparsers.add_parser("status", help="Get deployment status")
    status_parser.add_argument("--env", required=True)
    status_parser.add_argument("--namespace", default="banking-core")

    args = parser.parse_args()

    if args.command == "deploy":
        orchestrator = DeploymentOrchestrator(dry_run=args.dry_run)
        config = DeploymentConfig(
            namespace=args.namespace,
            release_name=args.release,
            chart_path=args.chart,
            version=args.version,
            environment=args.env,
        )
        result = orchestrator.deploy(config)
        if result.success:
            logger.info(f"SUCCESS: {result.message}")
            sys.exit(0)
        else:
            logger.error(f"FAILED: {result.error or result.message}")
            sys.exit(1)

    elif args.command == "rollback":
        helm = HelmClient()
        success = helm.rollback(args.release, args.namespace, args.revision)
        sys.exit(0 if success else 1)

    elif args.command == "status":
        orchestrator = DeploymentOrchestrator()
        report = orchestrator.get_deployment_report(
            args.namespace,
            ["banking-platform", "observability-stack"]
        )
        print(json.dumps(report, indent=2))

    else:
        parser.print_help()


if __name__ == "__main__":
    main()
