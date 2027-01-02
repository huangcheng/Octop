export const qwenHeaders = [
  "x-qwen-workspace-id",
  "x-qwen-caller-id",
  "x-qwen-agent-id",
];

export type HeaderRow = { name: string; value: string };

export function customHeaders(rows: HeaderRow[]) {
  if (!rows.length || rows.length > 8) return;
  const headers: Record<string, string> = {};
  for (const row of rows) {
    const name = row.name.toLowerCase();
    if (
      !/^x-[a-z0-9][a-z0-9-]{0,61}$/.test(name) ||
      name in headers ||
      !/^[!-~](?:[ -~]{0,510}[!-~])?$/.test(row.value)
    )
      return;
    headers[name] = row.value;
  }
  return headers;
}

// Read only the share fields emitted by Qwen Code. Never execute a command
// or forward its sample message or arbitrary curl options to the peer.
export function qwenShare(text: string) {
  const raw = text.trim();
  if (!raw || raw.length > 8192) return;
  try {
    let grant: Record<string, unknown>;
    if (raw.startsWith("{")) {
      grant = JSON.parse(raw);
    } else {
      const sample = raw.match(
        /^curl -s (\S+) -H 'A2A-Version: 1\.0' -H 'Authorization: Bearer ([\w-]+)' -H 'x-qwen-workspace-id: ([\w-]+)' -H 'x-qwen-caller-id: ([\w-]+)' -H 'x-qwen-agent-id: ([\w-]+)' -H 'content-type: application\/json' -d '(\{[^']*\})'$/i,
      );
      if (!sample) return;
      const [, endpoint, secret, workspaceId, callerId, agentId] = sample;
      grant = { endpoint, secret, workspaceId, callerId, agentId };
    }
    const { endpoint, secret, workspaceId, callerId, agentId } = grant;
    const ids = [workspaceId, callerId, agentId];
    if (
      typeof endpoint !== "string" ||
      typeof secret !== "string" ||
      !/^[\w-]{32,512}$/.test(secret) ||
      !ids.every((id) => typeof id === "string" && /^[\w-]{1,512}$/.test(id))
    )
      return;
    const url = new URL(endpoint);
    if (
      url.username ||
      url.password ||
      url.search ||
      url.hash ||
      url.pathname !== "/a2a/v1" ||
      (url.protocol !== "https:" &&
        !(
          url.protocol === "http:" &&
          ["localhost", "127.0.0.1", "[::1]"].includes(url.hostname)
        ))
    )
      return;
    return {
      url: url.origin,
      token: secret,
      headers: Object.fromEntries(
        qwenHeaders.map((key, i) => [key, String(ids[i])]),
      ),
    };
  } catch {
    return;
  }
}
