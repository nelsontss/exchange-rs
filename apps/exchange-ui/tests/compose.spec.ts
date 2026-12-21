import { expect, test } from "@playwright/test";

test("Compose serves deep links, cached assets and API routes separately", async ({
  request,
}) => {
  test.skip(!process.env.UI_BASE_URL, "Requires a running Nginx deployment");
  const shell = await request.get("/trade/BTC-USD");
  expect(shell.status()).toBe(200);
  expect(shell.headers()["cache-control"]).toContain("no-cache");
  const entry = (await shell.text()).match(/src="(\/assets\/[^"]+\.js)"/)?.[1];
  expect(entry).toBeTruthy();
  const script = await request.get(entry!, {
    headers: { "Accept-Encoding": "gzip" },
  });
  expect(script.status()).toBe(200);
  expect(script.headers()["content-encoding"]).toBe("gzip");
  expect(script.headers()["cache-control"]).toContain("immutable");
  for (const path of [
    "/assets/missing.js",
    "/v1/missing",
    "/gateway/missing",
  ]) {
    expect((await request.get(path)).status()).toBe(404);
  }
  for (const path of ["/v1/orders", "/v1/auth/me", "/v1/oauth/clients"]) {
    const response = await request.get(path);
    expect(response.status()).toBe(401);
    expect(response.headers()["cache-control"]).toContain("no-store");
  }
});
