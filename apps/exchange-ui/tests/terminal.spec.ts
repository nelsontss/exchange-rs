import { expect, test } from "@playwright/test";
test("live Rust services, pair navigation and responsive panels", async ({
  page,
}) => {
  await page.goto("/");
  await expect(page.getByRole("status")).toHaveText("Live");
  await expect(page.locator(".levels.buy .row").first()).toBeVisible();
  await expect(page.locator(".legend time")).toBeVisible();
  await page.getByTitle("Area chart").click();
  await page.getByRole("button", { name: "5m", exact: true }).click();
  await expect(page.locator(".legend time")).toBeVisible();
  await page.getByTitle("Expand chart").click();
  await page.keyboard.press("Escape");
  await page.locator(".selectPair").click();
  await page.getByLabel("Search markets").fill("ETH");
  await page.getByRole("link", { name: /ETH-USD/ }).click();
  await expect(page).toHaveURL(/trade\/ETH-USD/);
  await expect(page.getByRole("status")).toHaveText("Live");
  await page.setViewportSize({ width: 375, height: 812 });
  for (const [tab, selector] of [
    ["Book", ".book"],
    ["Trades", ".tape"],
    ["Chart", ".chart"],
  ]) {
    await page.getByRole("button", { name: tab, exact: true }).click();
    await expect(page.locator(selector)).toBeVisible();
    expect(
      await page.evaluate(() => document.documentElement.scrollWidth),
    ).toBeLessThanOrEqual(375);
  }
});
test("offset gap forces a new subscription and snapshot", async ({ page }) => {
  let connections = 0;
  await page.route("**/v1/book/**", (r) =>
    r.fulfill({
      json: { symbol: "BTC-USD", offset: connections * 10, bids: [], asks: [] },
    }),
  );
  await page.routeWebSocket("**/v1/ws/market", (ws) => {
    connections++;
    ws.onMessage((data) => {
      if (JSON.parse(String(data)).op === "ping") {
        ws.send(JSON.stringify({ type: "pong" }));
        if (connections === 1)
          ws.send(
            JSON.stringify({
              type: "delta",
              symbol: "BTC-USD",
              offset: 12,
              changes: [],
              ts: new Date().toISOString(),
            }),
          );
      }
    });
  });
  await page.goto("/");
  await expect(page.locator("footer")).toContainText("Offset 20");
  expect(connections).toBe(2);
});

test("updates depth, tape and volume once across the snapshot boundary", async ({
  page,
}) => {
  const symbol = "BTC-USD";
  await page.route("**/v1/book/**", (r) =>
    r.fulfill({
      json: { symbol, offset: 8, bids: [["10.00", "1.0000"]], asks: [] },
    }),
  );
  await page.route("**/v1/candles/**", (r) =>
    r.fulfill({ json: { symbol, interval: "1m", candles: [] } }),
  );
  await page.routeWebSocket("**/v1/ws/market", (ws) => {
    ws.onMessage((data) => {
      if (JSON.parse(String(data)).op !== "ping") return;
      const ts = new Date().toISOString();
      ws.send(JSON.stringify({ type: "pong" }));
      const delta = {
        symbol,
        ts,
        type: "delta",
        offset: 9,
        changes: [{ price: "10.00", quantity: "0.5000", side: "buy" }],
      };
      const trade = {
        symbol,
        ts,
        type: "trade",
        offset: 10,
        taker_side: "sell",
        price: "10.00",
        quantity: "0.5000",
      };
      for (const e of [delta, trade, trade]) ws.send(JSON.stringify(e));
    });
  });
  await page.goto("/");
  await expect(page.locator(".levels.buy .row")).toContainText("0.5000");
  await expect(page.locator(".tape .row:not(.labels)")).toHaveCount(1);
  await expect(page.locator(".legend")).toContainText("Vol 0.5000");
});
