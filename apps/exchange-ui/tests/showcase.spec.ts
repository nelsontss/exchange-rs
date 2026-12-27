import { expect, test } from "@playwright/test";
import { resolve } from "node:path";

test("showcase gates launch on a valid live book and follows tunnel changes", async ({
  page,
}) => {
  const site = "https://nelsontss.github.io/exchange-rs/";
  let origin = "https://first.trycloudflare.com";
  let online = true;
  await page.clock.install();
  await page.route("**/*", (route) => {
    const url = new URL(route.request().url());
    if (url.href.startsWith(site)) {
      const file = url.pathname.split("/").pop() || "index.html";
      if (file === "live.json") return route.fulfill({ json: { origin } });
      return route.fulfill({ path: resolve("../../showcase", file) });
    }
    if (url.origin === origin && url.pathname === "/v1/book/BTC-USD" && online)
      return route.fulfill({
        headers: {
          "Access-Control-Allow-Origin": "https://nelsontss.github.io",
        },
        json: { symbol: "BTC-USD", bids: [], asks: [] },
      });
    return route.abort();
  });
  await page.goto(site);
  const launch = page.locator("#launch");
  await expect(launch).toHaveAttribute("href", origin + "/trade/BTC-USD");
  for (const width of [1440, 900, 375, 320]) {
    await page.setViewportSize({ width, height: 820 });
    expect(
      await page.evaluate(() => document.documentElement.scrollWidth),
    ).toBe(width);
  }
  online = false;
  await page.clock.fastForward(30000);
  await expect(launch).toHaveAttribute("aria-disabled", "true");
  await expect(launch).not.toHaveAttribute("href");
  online = true;
  origin = "https://first.trycloudflare.com.example.org";
  await page.clock.fastForward(30000);
  await expect(page.locator("#status")).toHaveText("Demo unreachable");
  origin = "https://second.trycloudflare.com";
  await page.clock.fastForward(30000);
  await expect(launch).toHaveAttribute("href", origin + "/trade/BTC-USD");
});
