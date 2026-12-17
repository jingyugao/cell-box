"""Bind official OpenSandbox tools to an existing Cellbox project over stdio."""
import asyncio
import logging
import os
from pathlib import Path
import re
import sys
from urllib.parse import quote, urlsplit

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT / "python"))

from opensandbox import Sandbox
from opensandbox.adapters.factory import AdapterFactory
from opensandbox.config import ConnectionConfig
from opensandbox.models.sandboxes import SandboxEndpoint
from opensandbox_mcp.server import MCPServer, ServerState, ToolError, register_tools

TOOLS = {
    "command_run", "command_interrupt", "command_get_status", "command_get_logs",
    "file_read", "file_write", "file_delete", "file_search", "file_create_directories",
    "file_delete_directories", "file_move", "file_replace_contents", "sandbox_healthcheck",
}


async def bootstrap():
    script = (ROOT / "bootstrap.sh").read_text()
    digest = (ROOT / "execd.sha256").read_text().strip()
    for mode in ("probe", "install"):
        with open(ROOT / "execd.gz" if mode == "install" else os.devnull, "rb") as source:
            proc = await asyncio.create_subprocess_exec(
                "/usr/local/bin/cellbox", "exec", "--", "/bin/sh", "-c", script, "bootstrap", digest, mode,
                stdin=source, stdout=asyncio.subprocess.PIPE,
            )
            try:
                output, _ = await asyncio.wait_for(proc.communicate(), 120)
            finally:
                if proc.returncode is None:
                    proc.kill()
                    await proc.wait()
        if proc.returncode:
            raise ToolError("Cellbox attachment or execd startup failed")
        if re.fullmatch(rb"[a-f0-9]{64}", output):
            return output.decode()
        if output.strip() != b"install":
            break
    raise ToolError("Invalid execd bootstrap response")


async def connect(box):
    api = urlsplit(os.environ["CELLBOX_API_URL"])
    token = await bootstrap()
    config = ConnectionConfig(
        protocol=api.scheme, domain=api.netloc, follow_redirects=False,
    ).with_transport_if_missing()
    headers = {"X-Cellbox-Client-ID": os.environ["CELLBOX_CLIENT_ID"],
               "X-EXECD-ACCESS-TOKEN": token}
    # The trusted Cellbox gateway must consume its own bearer before forwarding.
    if bearer := os.getenv("CELLBOX_CLIENT_TOKEN"):
        headers["Authorization"] = "Bearer " + bearer
    endpoint = SandboxEndpoint(
        endpoint=f"{api.netloc}{api.path.rstrip('/')}/v1/boxes/{quote(box, safe='')}/services/44772",
        headers=headers,
    )
    factory = AdapterFactory(config)
    sandbox = Sandbox(
        sandbox_id="project", connection_config=config,
        sandbox_service=factory.create_sandbox_service(),
        filesystem_service=factory.create_filesystem_service(endpoint),
        command_service=factory.create_command_service(endpoint),
        health_service=factory.create_health_service(endpoint),
        metrics_service=factory.create_metrics_service(endpoint),
        egress_service=factory.create_egress_service(endpoint),
    )
    try:
        async with asyncio.timeout(10):
            while not await sandbox.is_healthy():
                await asyncio.sleep(0.2)
    except BaseException:
        await sandbox.close()
        raise
    return sandbox


class ProjectServer(MCPServer):
    def __init__(self, box):
        super().__init__("OpenSandbox", instructions="Always use sandbox_id='project'.")
        self.box = box
        self.state = ServerState()
        self.attach_lock = asyncio.Lock()
        register_tools(self, state=self.state)

    async def call_tool(self, name, arguments, context=None):
        if name not in TOOLS or arguments.get("sandbox_id") != "project":
            raise ToolError("Only sandbox_id='project' is available")
        async with self.attach_lock:
            if not await self.state.get("project"):
                await self.state.add(await connect(self.box))
        return await super().call_tool(name, arguments, context)

    async def serve(self):
        for tool in await self.list_tools():
            if tool.name not in TOOLS:
                self.remove_tool(tool.name)
        try:
            await self.run_stdio_async()
        finally:
            if sandbox := await self.state.get("project"):
                await sandbox.close()


if __name__ == "__main__":
    logging.getLogger("httpx").setLevel(logging.WARNING)
    asyncio.run(ProjectServer(sys.argv[1]).serve())
