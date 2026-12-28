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

test("service map supports hover, pinned details, keyboard and stale samples", async ({
  page,
}) => {
  const site = "https://nelsontss.github.io/exchange-rs/";
  await page.clock.install();
  let age = 0;
  await page.route("**/*", (route) => {
    const url = new URL(route.request().url());
    const file = url.pathname.split("/").pop() || "index.html";
    if (file === "live.json")
      return route.fulfill({
        json: { origin: "https://preview.trycloudflare.com" },
      });
    if (url.href.startsWith(site))
      return route.fulfill({ path: resolve("../../showcase", file) });
    const headers = {
      "Access-Control-Allow-Origin": "https://nelsontss.github.io",
    };
    if (file === "metrics.json")
      return route.fulfill({
        headers,
        json: {
          sampledAt: Date.now() - age,
          disk: {
            totalMiB: 16384,
            usedMiB: 10240,
            availableMiB: 5120,
            usedPercent: 62.5,
          },
          services: {
            "engine-pod": { ops: 36.4, cpu: 1.75, memory: 8 },
            "market-data": { ops: 0, cpu: 0, memory: 4 },
          },
        },
      });
    return route.fulfill({
      headers,
      json: { symbol: "BTC-USD", bids: [], asks: [] },
    });
  });
  await page.goto(site);
  const map = page.locator("#map");
  const readings = page.locator("#readings");
  await expect(map.locator("button")).toHaveCount(12);
  await expect(map.locator(".band-title")).toHaveText([
    "Entry",
    "APIs",
    "Logic",
    "Event bus",
    "Storage",
  ]);
  await expect(
    map.getByRole("group", { name: "Logic" }).locator("strong"),
  ).toHaveText(["WAL", "Engine pod", "Checkpoints"]);
  const apis = map.getByRole("group", { name: "APIs" }).locator("button");
  await expect(apis.locator("strong")).toHaveText([
    "Private market data",
    "Identity",
    "Order service",
    "Public market data",
  ]);
  for (const width of [320, 1280]) {
    await page.setViewportSize({ width, height: 820 });
    const rows = await apis.evaluateAll((items) =>
      items.map((item) => item.getBoundingClientRect().top),
    );
    expect(new Set(rows).size).toBe(1);
  }
  await expect(page.locator("#disk-summary")).toHaveText(
    "62.5% used · 5.00 GiB available of 16.00 GiB",
  );
  await expect(page.locator("#disk-usage")).toHaveJSProperty("value", 62.5);
  await expect(readings).toContainText("36.40");
  await expect(readings).toContainText("1.75%");
  await expect(page.locator("#wires path.active")).toHaveCount(7);
  const links = page.locator("#wires > path");
  await expect(links).toHaveCount(24);
  for (const [from, to] of [
    ["private-market-data", "identity"],
    ["order-gateway", "identity"],
    ["market-data", "engine-pod"],
    ["exchange-ui", "private-market-data"],
    ["exchange-ui", "market-data"],
  ]) {
    const request = page.locator(
      `#wires .request[data-from="${from}"][data-to="${to}"]`,
    );
    await expect(request).toHaveCSS("stroke-dasharray", "none");
    await expect(request).toHaveCSS("animation-name", "none");
  }
  await expect(page.locator("#wires .stream")).toHaveCount(8);
  const events = page.locator(
    '#wires .stream[data-from="engine-pod"][data-to="kafka"]',
  );
  await expect(events).toHaveCSS("animation-name", "flow");
  await page.emulateMedia({ reducedMotion: "reduce" });
  await expect(events).toHaveCSS("animation-name", "none");
  await expect(events).not.toHaveCSS("stroke-dasharray", "none");
  const data = map.getByText("Public market data", { exact: true });
  await data.hover();
  await expect(readings).toContainText("Events/s");
  await expect(readings).toContainText("0.00");
  await data.click();
  await map.getByText("Kafka", { exact: true }).hover();
  await expect(page.locator("#component")).toHaveText("Public market data");
  await page.keyboard.press("Escape");
  await map.locator("button").filter({ hasText: "Engine pod" }).focus();
  await expect(page.locator("#reference")).toHaveAttribute(
    "href",
    /engine-pod.md$/,
  );
  age = 60000;
  await page.clock.fastForward(10000);
  await expect(page.locator("#sample")).toHaveText("Metrics unavailable");
  await expect(page.locator(".disk")).toBeHidden();
  await expect(readings).not.toContainText("36.40");
  await expect(page.locator("#launch")).toHaveAttribute("href", /BTC-USD$/);
});
