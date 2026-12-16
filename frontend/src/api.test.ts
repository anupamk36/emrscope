import { describe, expect, it, vi } from "vitest";
import { ApiError, AuthRequiredError, getJob, getRuns, startAnalyze } from "./api";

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
});
