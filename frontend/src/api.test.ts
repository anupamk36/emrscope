import { describe, expect, it, vi } from "vitest";
import {
  ApiError, AuthRequiredError, chatRun, diagnoseRun, getJob, getProfiles, getResult, getRuns, startAnalyze,
} from "./api";

function respond(status: number, body: unknown) {
  const fetchMock = vi.fn().mockResolvedValue(
    new Response(JSON.stringify(body), {
      status,
      headers: { "Content-Type": "application/json" },
    }),
  );
  vi.stubGlobal("fetch", fetchMock);
  return fetchMock;
}

describe("api", () => {
  it("maps a 401 to AuthRequiredError with the hint and kind", async () => {
    respond(401, {
      error: "AWS credentials for profile 'dca' have expired. Run: aws sso login --profile dca",
      hint: "aws sso login --profile dca",
      kind: "expired",
    });
    const err = await getRuns({ profile: "dca" }).catch((e: unknown) => e);
    expect(err).toBeInstanceOf(AuthRequiredError);
    expect(err).toMatchObject({ hint: "aws sso login --profile dca", kind: "expired", status: 401 });
  });

  it("maps a 403 with a kind to AuthRequiredError(denied)", async () => {
    respond(403, {
      error: "Access denied for ListClusters. See `emrscope iam-policy` for required permissions.",
      hint: "emrscope iam-policy",
      kind: "denied",
    });
    const err = await getRuns({}).catch((e: unknown) => e);
    expect(err).toBeInstanceOf(AuthRequiredError);
    expect(err).toMatchObject({ hint: "emrscope iam-policy", kind: "denied", status: 403 });
  });

  it("keeps other errors as ApiError", async () => {
    respond(400, { error: "Invalid region 'x'", hint: null, kind: null });
    const err = await getRuns({ region: "x" }).catch((e: unknown) => e);
    expect(err).toBeInstanceOf(ApiError);
    expect(err).not.toBeInstanceOf(AuthRequiredError);
    expect((err as ApiError).message).toBe("Invalid region 'x'");
  });

  it("sends only non-blank run filters", async () => {
    const fetchMock = respond(200, []);
    await getRuns({ profile: "dca", region: "", platform: "serverless", since: "7d", name: "" });
    expect(fetchMock).toHaveBeenCalledWith("/api/runs?profile=dca&platform=serverless&since=7d",
      expect.anything());
  });

  it("posts analyze requests as JSON", async () => {
    const fetchMock = respond(200, { job_id: "abc" });
    await expect(startAnalyze({ ref: "j-ABC/s-XYZ", refresh: true })).resolves.toEqual({ job_id: "abc" });
    const [url, init] = fetchMock.mock.calls[0];
    expect(url).toBe("/api/analyze");
    expect(init.method).toBe("POST");
    expect(init.headers["Content-Type"]).toBe("application/json");
    expect(JSON.parse(init.body)).toEqual({ ref: "j-ABC/s-XYZ", refresh: true });
  });

  it("leaves a blank profile and region out of the analyze body", async () => {
    const fetchMock = respond(200, { job_id: "abc" });
    await startAnalyze({ ref: "j-ABC/s-XYZ", profile: "", region: null, refresh: false });
    expect(JSON.parse(fetchMock.mock.calls[0][1].body)).toEqual({ ref: "j-ABC/s-XYZ", refresh: false });
  });

  it("sends no profile param for default credentials", async () => {
    const fetchMock = respond(200, []);
    await getRuns({ profile: "", since: "7d" });
    expect(fetchMock.mock.calls[0][0]).toBe("/api/runs?since=7d");
  });

  it("encodes the job id in the path", async () => {
    const fetchMock = respond(200, { job_id: "a/b" });
    await getJob("a/b");
    expect(fetchMock.mock.calls[0][0]).toBe("/api/jobs/a%2Fb");
  });

  it("sends X-Emrscope: 1 on every request, alongside call-specific headers", async () => {
    const fetchMock = vi.fn().mockImplementation(async () => new Response("[]", { status: 200 }));
    vi.stubGlobal("fetch", fetchMock);
    await getProfiles();
    await getRuns({ since: "1h" });
    await getResult("j-ABC__s-XYZ");
    await startAnalyze({ ref: "j-ABC/s-XYZ" });
    await diagnoseRun("j-ABC__s-XYZ");
    await diagnoseRun("j-ABC__s-XYZ", true);
    await chatRun("j-ABC__s-XYZ", { question: "Stage 1?", history: [], analysed_at: "t1", traces: true,
      source: { repo: "dca-data-merger", sha: "a".repeat(40) } });
    for (const [, init] of fetchMock.mock.calls) {
      expect(init.headers["X-Emrscope"]).toBe("1");
    }
    expect(fetchMock.mock.calls[3][1].headers["Content-Type"]).toBe("application/json");
    expect(fetchMock.mock.calls[4][1].headers["X-EMRScope-Copilot"]).toBe("confirm");
    expect(fetchMock.mock.calls[5][1].headers["X-EMRScope-Copilot"]).toBe("confirm-traces");
    expect(fetchMock.mock.calls[6][1].headers["X-EMRScope-Copilot"]).toBe("confirm-traces-source");
  });

  it("returns per-platform warnings and the continuation token for the selected discovery window", async () => {
    vi.stubGlobal("fetch", vi.fn().mockResolvedValue(new Response(JSON.stringify([]), {
      status: 200,
      headers: {
        "Content-Type": "application/json",
        "X-Emrscope-Warnings": JSON.stringify(["serverless runs unavailable: EndpointConnectionError"]),
        "X-EMRScope-Older": "next-window",
      },
    })));
    const runs = await getRuns({ since: "7d", window: true, older: "opaque+cursor" });
    expect(fetch).toHaveBeenCalledWith("/api/runs?since=7d&older=opaque%2Bcursor&window=true", expect.anything());
    expect([...runs]).toEqual([]);
    expect(runs.older).toBe("next-window");
    expect(runs.warnings).toEqual(["serverless runs unavailable: EndpointConnectionError"]);
  });

  it("ignores a malformed warnings header", async () => {
    vi.stubGlobal("fetch", vi.fn().mockResolvedValue(new Response("[]", {
      status: 200, headers: { "X-Emrscope-Warnings": "not json" },
    })));
    expect((await getRuns({})).warnings).toBeUndefined();
  });
});
