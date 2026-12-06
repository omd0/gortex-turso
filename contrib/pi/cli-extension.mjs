import { execFile } from "node:child_process";
import { homedir } from "node:os";
import { basename, isAbsolute, join, relative, sep } from "node:path";
import { Text } from "@earendil-works/pi-tui";

const launcher = process.env.GORTEX_BIN || join(homedir(), ".local", "bin", "gortex");
const orbit = [0, 1, 2, 5, 8, 7, 6, 3];
const statusKey = "gortex.cli";
const gortexMcpTool = /^(?:mcp__gortex(?:[-_][a-z0-9]+)*__|mcp_gortex(?:[-_][a-z0-9]+)*_)/i;

function healthSummary(status, cwd) {
  const repos = status.tracked_repos ?? [];
  const ready = status.ready ? "✓ Gortex is ready" : "○ Gortex is not ready";
  const backend = status.search_backend?.name;
  const details = [status.version, backend === "sqlite-fts5" ? "SQLite / FTS5" : backend].filter(Boolean);
  const current = repos.map(repo => repo.path).filter(root => {
    if (!root) return false;
    const path = relative(root, cwd);
    return path !== ".." && !path.startsWith(`..${sep}`) && !isAbsolute(path);
  }).sort((a, b) => b.length - a.length)[0];
  return [
    [ready, ...details].join(" · "),
    `Tracked repositories (${repos.length}): ${repos.map(repo => repo.path ? basename(repo.path) : repo.prefix).join(", ") || "none"}`,
    `Current directory: ${current ? `tracked by ${basename(current)}` : "not tracked"}`,
  ].join("\n");
}

function displayResult(operation, text) {
  let payload;
  try {
    payload = JSON.parse(text);
  } catch {
    // Non-JSON results still have a useful expanded view.
  }
  const full = payload?.format === "text" && typeof payload.text === "string" ? payload.text : text;
  const label = operation.replaceAll("_", " ");
  const evidence = operation === "explore" ? (full.match(/·\s*EVIDENCE:\s*ranked #\d+/g)?.length ?? 0) : 0;
  if (evidence) return { summary: `Explore complete · ${evidence} ranked evidence ${evidence === 1 ? "item" : "items"}`, full };
  const total = payload?.total;
  if (Array.isArray(payload?.results) && Number.isSafeInteger(total) && total >= 0) {
    return { summary: `${label} · ${total} ${total === 1 ? "result" : "results"}`, full };
  }
  const message = [payload?.message, payload?.error].find(value => typeof value === "string" && value.trim());
  return { summary: message?.split("\n", 1)[0] ?? `${label} result`, full };
}

function executeCLI(args, cwd, signal, input) {
  return new Promise((resolve, reject) => {
    const child = execFile(launcher, ["--no-progress", ...args], {
      cwd, signal, timeout: 120_000, maxBuffer: 4 * 1024 * 1024,
    }, (error, stdout, stderr) => {
      if (error) reject(error.name === "AbortError" ? error : new Error(stderr.trim() || error.message));
      else resolve(stdout.trim());
    });
    child.stdin.on("error", () => {}); // Early exit is reported by execFile.
    child.stdin.end(input);
  });
}

export default function gortexCLI(pi) {
  const active = new Set();
  let timer;

  function hideDuplicateTools() {
    const tools = pi.getActiveTools();
    const kept = tools.filter(name => !gortexMcpTool.test(name));
    if (kept.length !== tools.length) pi.setActiveTools(kept);
  }
  pi.on("before_agent_start", hideDuplicateTools);
  pi.on("tool_call", event => {
    if (gortexMcpTool.test(event.toolName)) {
      hideDuplicateTools();
      return { block: true, reason: "Use the standalone gortex tool; duplicate Gortex MCP tools are disabled." };
    }
  });

  async function withActivity(ctx, work) {
    if (!ctx.hasUI) return work();
    const call = Symbol();
    active.add(call);
    if (!timer) {
      let frame = 0;
      const draw = () => {
        const lit = orbit[frame++ % orbit.length];
        const dots = Array.from({ length: 9 }, (_, i) =>
          ctx.ui.theme.fg(i === lit ? "accent" : "dim", "●"));
        ctx.ui.setStatus(statusKey, `Gortex ${dots.slice(0, 3).join("")} ${dots.slice(3, 6).join("")} ${dots.slice(6).join("")}`);
      };
      draw();
      timer = setInterval(draw, 90);
      timer.unref();
    }
    try {
      return await work();
    } finally {
      active.delete(call);
      if (!active.size) {
        clearInterval(timer);
        timer = undefined;
        ctx.ui.setStatus(statusKey, undefined);
      }
    }
  }

  pi.registerTool({
    name: "gortex",
    label: "Gortex",
    description: "Call a Gortex graph operation in the current repository through the local CLI. Start with search_symbols, find_usages, get_symbol_source, or capabilities for discovery. daemon_status also works outside tracked repositories and returns a short health summary.",
    parameters: {
      type: "object",
      properties: {
        tool: { type: "string", pattern: "^[a-z][a-z0-9_]*$" },
        arguments: { type: "object", additionalProperties: true },
      },
      required: ["tool"],
      additionalProperties: false,
    },
    async execute(_id, params, signal, onUpdate, ctx) {
      const health = params.tool === "daemon_status";
      const args = health ? ["daemon", "status", "--format", "json"]
        : ["call", params.tool, "--repo", ctx.cwd, "--json", "-", "--format", "json"];
      let timer;
      let activity;
      if (ctx.hasUI && onUpdate) {
        let frame = 0;
        const paint = () => {
          activity = orbit[frame++ % orbit.length];
          onUpdate({ content: [], details: { activity, operation: params.tool } });
        };
        paint();
        timer = setInterval(paint, 90);
        timer.unref();
      }
      let text;
      try {
        text = await executeCLI(args, ctx.cwd, signal, health ? undefined : JSON.stringify(params.arguments ?? {}));
      } finally {
        clearInterval(timer);
      }
      if (health) {
        return {
          content: [{ type: "text", text: healthSummary(JSON.parse(text), ctx.cwd) }],
          details: { healthDiagnostics: text, activity },
        };
      }
      return {
        content: [{ type: "text", text }],
        details: { display: displayResult(params.tool, text), activity },
      };
    },
    renderResult(result, { expanded, isPartial }, theme, context) {
      const render = (text) => {
        if (!Number.isInteger(result.details?.activity)) return new Text(text, 0, 0);
        const dots = Array.from({ length: 9 }, (_, i) =>
          theme.fg(i === result.details.activity ? "accent" : "dim", "●"));
        const lines = text.split("\n");
        for (let i = 0; i < 3; i++) {
          const row = dots.slice(i * 3, i * 3 + 3).join(" ");
          lines[i] = lines[i] ? `${row}   ${lines[i]}` : row;
        }
        return new Text(lines.join("\n"), 0, 0);
      };
      if (isPartial && Number.isInteger(result.details?.activity)) {
        return render(`Gortex · ${result.details.operation.replaceAll("_", " ")}`);
      }
      const text = result.content.filter(part => part.type === "text").map(part => part.text).join("\n");
      const diagnostics = result.details?.healthDiagnostics;
      if (typeof diagnostics === "string") {
        return render(expanded ? `${text}\n\n${diagnostics}` :
          `${text}\n${theme.fg("dim", "Ctrl+O to expand diagnostics")}`);
      }
      if (context?.isError) return new Text(text, 0, 0);
      const display = result.details?.display;
      if (display) {
        return render(`${display.summary}\n${theme.fg("dim", "Ctrl+O to expand output")}` +
          (expanded ? `\n\n${display.full}` : ""));
      }
      const lines = text.split("\n");
      return new Text(expanded || lines.length <= 8 ? text :
        `${lines.slice(0, 8).join("\n")}\n${theme.fg("dim", "Ctrl+O to expand output")}`, 0, 0);
    },
  });
  pi.registerCommand("gortex-health", {
    description: "Ping the live Gortex daemon without a model call",
    async handler(_args, ctx) {
      try {
        const raw = await withActivity(ctx, () => executeCLI(["daemon", "status", "--format", "json"], ctx.cwd));
        const health = JSON.parse(raw);
        ctx.ui.notify(healthSummary(health, ctx.cwd), health.ready ? "info" : "warning");
      } catch (error) {
        ctx.ui.notify(`Gortex: ${error.message}`, "error");
      }
    },
  });
}
