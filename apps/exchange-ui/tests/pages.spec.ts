import { audit } from "./audit";
import { test, expect } from "@playwright/test";
import { randomUUID } from "node:crypto";

test("directory search and favorites carry into the mobile terminal", async ({
  page,
}) => {
  await page.setViewportSize({ width: 375, height: 812 });
  await page.goto("/markets");
  await page.getByLabel("Search markets").fill("eth");
  await page.getByLabel("Favorite ETH-USD").click();
  await page.getByLabel("Search markets").clear();
  await page.getByRole("button", { name: "Favorites" }).click();
  await expect(page.locator(".quote")).toHaveCount(1);
  expect(
    await page.evaluate(() => document.documentElement.scrollWidth),
  ).toBeLessThanOrEqual(375);
  await page.locator(".quoteLink").last().click();
  await expect(page).toHaveURL(/trade\/ETH-USD/);
  await expect(page.locator('.pair button[title="Favorite"]')).toHaveAttribute(
    "aria-pressed",
    "true",
  );
});

test("@isolated private pages, OAuth lifecycle, history pagination and cancellation", async ({
  page,
  request,
}) => {
  const origin = process.env.ISOLATED_UI_URL;
  test.skip(!origin, "Requires a disposable exchange");
  test.setTimeout(60000);
  const credentials = {
    username: "ui_" + randomUUID().slice(0, 12),
    password: randomUUID(),
  };
  const create = await request.post(origin + "/v1/auth/register", {
    data: credentials,
  });
  expect(create.status()).toBe(201);
  const login = await request.post(origin + "/v1/auth/login", {
    data: credentials,
  });
  const { access_token, refresh_token } = await login.json();
  for (let i = 0; i < 21; i++) {
    const response = await request.post(origin + "/gateway/v1/orders", {
      headers: { Authorization: "Bearer " + access_token },
      data: {
        request_id: randomUUID(),
        symbol: "ETH-USD",
        side: "buy",
        price: "1.00",
        quantity: "0.001",
        time_in_force: "gtc",
      },
    });
    expect(response.status()).toBe(201);
  }
  await request.post(origin + "/v1/auth/logout", { data: { refresh_token } });
  await page.goto(origin + "/orders");
  await page.getByText("Sign in to continue").click();
  const dialog = page.getByRole("dialog");
  await dialog.getByLabel("Username").fill(credentials.username);
  await dialog.getByLabel("Password").fill(credentials.password);
  await dialog.getByRole("button", { name: "Sign in" }).click();
  await page.getByLabel("Market", { exact: true }).selectOption("ETH-USD");
  await expect(page.locator("a.historyRow")).toHaveCount(20, {
    timeout: 15000,
  });
  await audit(page);
  await page.getByText("Next", { exact: true }).click();
  await expect(page.locator("a.historyRow")).toHaveCount(1);
  await page.setViewportSize({ width: 375, height: 812 });
  expect(
    await page.evaluate(() => document.documentElement.scrollWidth),
  ).toBeLessThanOrEqual(375);
  await page.locator("a.historyRow").click();
  await expect(dialog).toContainText("Request ID");
  await dialog.getByText("Cancel order").click();
  await expect(dialog).toContainText("cancelled", { timeout: 12000 });
  await dialog.getByLabel("Close").click();
  await expect(dialog).toHaveCount(0);
  await expect(page.locator(".pages")).toContainText("Page 2");
  await page.getByLabel("Status", { exact: true }).selectOption("cancelled");
  await expect(page.locator("a.historyRow")).toHaveCount(1);
  await page.getByRole("link", { name: "Account", exact: true }).click();
  await expect(page.locator(".identity")).toContainText(credentials.username);
  await audit(page);
  await page.getByText("Manage clients").click();
  await page.getByText("New client").click();
  await audit(page);
  await dialog.getByLabel("Client name").fill("Test bot");
  await expect(dialog.getByLabel(/Read/)).toBeChecked();
  await expect(dialog.getByLabel(/Trade/)).not.toBeChecked();
  await dialog.getByLabel(/Read/).uncheck();
  await dialog.getByText("Create client", { exact: true }).click();
  await expect(dialog.getByRole("alert")).toContainText("at least one");
  await dialog.getByLabel(/Read/).check();
  await dialog.getByText("Create client", { exact: true }).click();
  await expect(dialog.getByLabel("Copy Client secret")).toBeVisible();
  await dialog.getByText("I’ve saved the secret").click();
  await expect(page.locator(".clientRow")).toContainText("Test bot");
  await expect(page.getByLabel("Copy Client secret")).toHaveCount(0);
  await expect(page.locator(".clientRow")).not.toContainText("trade");
  await page.setViewportSize({ width: 375, height: 812 });
  expect(
    await page.evaluate(() => document.documentElement.scrollWidth),
  ).toBeLessThanOrEqual(375);
  await page.getByText("Revoke", { exact: true }).click();
  await dialog.getByRole("button", { name: "Revoke client" }).click();
  await expect(page.getByText("No active clients")).toBeVisible();
  await page.getByRole("button", { name: "Sign out", exact: true }).click();
  await expect(page.getByText("Sign in to continue")).toBeVisible();
});
