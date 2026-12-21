import { test, expect } from "@playwright/test";
import { audit } from "./audit";
test.beforeEach(async ({ page }) => {
  await page.emulateMedia({ reducedMotion: "reduce" });
  await page.route("**/v1/book/**", (r) =>
    r.fulfill({
      json: {
        symbol: "BTC-USD",
        offset: 1,
        bids: [["60000.00", "1.0000"]],
        asks: [["60000.10", "0.5000"]],
      },
    }),
  );
  await page.route("**/v1/candles/**", (r) =>
    r.fulfill({
      json: {
        symbol: "BTC-USD",
        interval: "1m",
        candles: [
          {
            ts: "2026-01-02T03:04:00Z",
            open: "59990.00",
            high: "60001.00",
            low: "59980.00",
            close: "60000.00",
            volume: "0.5000",
          },
        ],
      },
    }),
  );
  await page.routeWebSocket("**/v1/ws/market", (ws) =>
    ws.onMessage((s) => {
      if (JSON.parse(String(s)).op === "ping")
        ws.send(JSON.stringify({ type: "pong" }));
    }),
  );
});
test("keyboard access to market data, order entry and authentication", async ({
  page,
}) => {
  await page.goto("/trade/BTC-USD");
  const button = page.getByRole("button", { name: "View candle data" });
  await expect(button).toBeEnabled();
  await page.keyboard.press("Tab");
  await expect(page.getByText("Skip to content")).toBeFocused();
  await page.keyboard.press("Enter");
  await expect(page.locator("main")).toBeFocused();
  await audit(page);
  await button.focus();
  await page.keyboard.press("Enter");
  await expect(page.getByRole("dialog").getByRole("table")).toContainText(
    "59990.00",
  );
  await audit(page);
  await page.keyboard.press("Escape");
  await expect(button).toBeFocused();
  await page.getByRole("button", { name: /Use bid price/ }).press("Enter");
  await expect(page.locator("#limit-price")).toBeFocused();
  await expect(page.locator("#limit-price")).toHaveValue("60000.00");
  await page.getByRole("button", { name: "Sign in to trade" }).press("Enter");
  await expect(page.getByLabel("Username")).toBeFocused();
  await audit(page);
  await page.keyboard.press("Escape");
  await expect(
    page.getByRole("button", { name: "Sign in to trade" }),
  ).toBeFocused();
});
test("narrow layouts and public navigation", async ({ page }) => {
  await page.setViewportSize({ width: 320, height: 720 });
  await page.goto("/trade/BTC-USD");
  await expect(page.locator(".legend time")).toBeVisible();
  for (const tab of ["Chart", "Book", "Trade", "Trades", "Orders"]) {
    await page.getByRole("button", { name: tab, exact: true }).click();
    expect(
      await page.evaluate(() => document.documentElement.scrollWidth),
      tab,
    ).toBeLessThanOrEqual(320);
  }
  await page.getByRole("link", { name: "Markets" }).click();
  await expect(page.locator(".quote")).toHaveCount(2);
  await audit(page);
  for (const label of ["Orders", "Account"]) {
    await page.getByRole("link", { name: label, exact: true }).click();
    await expect(page.getByText("Sign in to continue")).toBeVisible();
    await audit(page);
  }
});
