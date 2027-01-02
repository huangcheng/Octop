import { describe, expect, it } from "vitest";
import { customHeaders, qwenShare } from "./peerCredentials";

const secret = "s".repeat(43);
const grant = {
  endpoint: "https://peer.example/a2a/v1",
  secret,
  workspaceId: "work",
  callerId: "share_1",
  agentId: "ag_id-2",
};
const curl = `curl -s ${grant.endpoint} -H 'A2A-Version: 1.0' -H 'Authorization: Bearer ${secret}' -H 'x-qwen-workspace-id: work' -H 'x-qwen-caller-id: share_1' -H 'x-qwen-agent-id: ag_id-2' -H 'content-type: application/json' -d '{"jsonrpc":"2.0","method":"SendMessage"}'`;

describe("A2A peer credentials", () => {
  it("extracts only the Qwen origin, grant and routing IDs", () => {
    for (const text of [curl, JSON.stringify({ ...grant, extras: "ignore" })]) {
      expect(qwenShare(text)).toEqual({
        url: "https://peer.example",
        token: secret,
        headers: {
          "x-qwen-workspace-id": "work",
          "x-qwen-caller-id": "share_1",
          "x-qwen-agent-id": "ag_id-2",
        },
      });
    }
  });
  it("rejects invalid grants, endpoints and extra shell commands", () => {
    for (const text of [
      curl + "; echo ignored",
      curl.replace("https:", "http:"),
      curl.replace("peer.example", "user@peer.example"),
      curl.replace("/a2a/v1", "/a2a/v1?key=bad"),
      curl.replace("share_1", ""),
      curl.replace(secret, "short"),
      JSON.stringify({ ...grant, agentId: 42 }),
      JSON.stringify({ ...grant, workspaceId: "ws\r\nx-bad" }),
      "{not json",
    ]) {
      expect(qwenShare(text)).toBeUndefined();
    }
  });
  it("rejects ambiguous, malformed or oversized header sets", () => {
    const row = { name: "X-Key", value: "value" };
    expect(customHeaders([row])).toEqual({ "x-key": "value" });
    for (const rows of [
      [],
      [row, { ...row, name: "x-key" }],
      [{ ...row, name: "Authorization" }],
      [{ ...row, value: "bad\ninput" }],
      Array.from({ length: 9 }, (_, i) => ({ ...row, name: "X-Key" + i })),
    ]) {
      expect(customHeaders(rows)).toBeUndefined();
    }
  });
});
