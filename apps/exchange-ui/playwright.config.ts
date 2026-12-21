import { defineConfig } from "@playwright/test";
const preview = process.env.UI_PREVIEW === "1";
const port = preview ? 4173 : 5173;
const external = process.env.UI_BASE_URL;
const baseURL = external || "http://127.0.0.1:" + port;
export default defineConfig({
  testDir: "tests",
  use: { channel: process.env.CHROME_CHANNEL, baseURL },
  webServer: external
    ? undefined
    : {
        command:
          "npm run " +
          (preview ? "preview" : "dev") +
          " -- --host 127.0.0.1 --port " +
          port +
          " --strictPort",
        url: baseURL,
        reuseExistingServer: !preview && !process.env.CI,
      },
});
