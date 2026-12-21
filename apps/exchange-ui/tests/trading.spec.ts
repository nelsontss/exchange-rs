import { test, expect } from "@playwright/test";
import { randomUUID } from "node:crypto";

test("register, submit, cancel, sign out and sign back in through Rust services", async ({
  page,
}) => {
  const name = "ui_" + randomUUID().slice(0, 12);
  const password = randomUUID();
  // Shorten the client timer while using the real identity rotation endpoint.
  await page.route(
    "**/v1/auth/login",
    async (route) => {
      const response = await route.fetch();
      await route.fulfill({
        response,
        json: { ...(await response.json()), expires_in: 61 },
      });
    },
    { times: 1 },
  );
  const refresh = page.waitForResponse((r) =>
    r.url().endsWith("/v1/auth/refresh"),
  );
  await page.goto("/trade/BTC-USD");
  const ticket = page.locator(".ticket");
  await ticket.getByLabel("Price").fill("1.00");
  await ticket.getByLabel("Quantity").fill("0.0001");
  await ticket.getByRole("button", { name: "Sign in to trade" }).click();
  const dialog = page.getByRole("dialog");
  await dialog.getByText("Create account").click();
  const credentials = async () => {
    await dialog.getByLabel("Username").fill(name);
    await dialog.getByLabel("Password").fill(password);
  };
  await credentials();
  await dialog.getByText("Create account", { exact: true }).last().click();
  await expect(page.locator(".account")).toContainText(name);
  await expect(page.locator(".orders small")).toHaveText("Private · Connected");
  expect((await refresh).status()).toBe(200);
  await ticket.getByRole("button", { name: "Buy BTC" }).click();
  await expect(ticket.locator(".feedback")).toContainText("accepted");
  await expect(page.locator(".order")).toContainText("1.00");
  await page.getByRole("button", { name: "Cancel", exact: true }).click();
  await expect(ticket.locator(".feedback")).toContainText("cancelled");
  await expect(page.locator(".order")).toHaveCount(0);
  await page.getByRole("button", { name: "Sign out" }).click();
  await page.getByRole("button", { name: "Sign in", exact: true }).click();
  await credentials();
  await dialog.getByRole("button", { name: "Sign in", exact: true }).click();
  await expect(page.locator(".account")).toContainText(name);
  await page.getByRole("button", { name: "Sign out" }).click();
});

test("@isolated two participants receive partial fill, rejection, cancellation and done reports", async ({
  browser,
}) => {
  const origin = process.env.ISOLATED_UI_URL;
  test.skip(
    !origin,
    "Requires an isolated exchange with an empty BTC-USD book",
  );
  async function participant() {
    const p = await browser.newPage();
    await p.goto(origin + "/trade/BTC-USD");
    await p.getByRole("button", { name: "Sign in", exact: true }).click();
    const dialog = p.getByRole("dialog");
    await dialog.getByText("Create account").click();
    await dialog.getByLabel("Username").fill("ui_" + randomUUID().slice(0, 12));
    await dialog.getByLabel("Password").fill(randomUUID());
    await dialog.getByRole("button", { name: "Create account" }).click();
    await expect(p.locator(".orders small")).toHaveText("Private · Connected");
    await p.locator(".ticket").getByLabel("Price").fill("100.00");
    return p;
  }
  const maker = await participant(),
    taker = await participant();
  try {
    const sell = maker.locator(".ticket"),
      buy = taker.locator(".ticket");
    await sell.getByRole("button", { name: "Sell", exact: true }).click();
    await sell.getByLabel("Quantity").fill("0.0002");
    await sell.getByRole("button", { name: "Sell BTC" }).click();
    await expect(maker.locator(".latest")).toContainText("accepted");
    await buy.getByLabel("Quantity").fill("0.0001");
    await buy.getByLabel("Time in force").selectOption("post_only");
    await buy.getByRole("button", { name: "Buy BTC" }).click();
    await expect(taker.locator(".latest")).toContainText("rejected");
    await buy.getByLabel("Time in force").selectOption("ioc");
    await buy.getByRole("button", { name: "Buy BTC" }).click();
    await expect(maker.locator(".order")).toContainText("0.0001 / 0.0002");
    await expect(taker.locator(".latest")).toContainText("filled");
    await maker.getByRole("button", { name: "Cancel", exact: true }).click();
    await maker.getByText("Live reports").click();
    await expect(maker.locator(".report")).toHaveCount(4);
    await expect(maker.locator(".report").first()).toContainText("cancelled");
    await expect(
      maker.locator(".report").filter({ hasText: "maker" }),
    ).toHaveCount(1);
  } finally {
    await maker.close();
    await taker.close();
  }
});
