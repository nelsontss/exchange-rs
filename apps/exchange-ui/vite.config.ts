import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";
import tailwind from "@tailwindcss/vite";
const target = process.env.MARKET_DATA_URL || "http://127.0.0.1:8082";
const privateData = process.env.PRIVATE_DATA_URL || "http://127.0.0.1:8083";
const identity = process.env.IDENTITY_URL || "http://127.0.0.1:8084";
export default defineConfig({
  plugins: [react(), tailwind()],
  define: {
    __SYMBOLS__: JSON.stringify(
      process.env.MARKET_DATA_SYMBOLS ||
        "BTC-USD:0.01:0.0001,ETH-USD:0.01:0.0001",
    ),
  },
  server: {
    proxy: {
      "/v1/auth/": identity,
      "/v1/oauth/clients": identity,
      "/v1/ws/private": { target: privateData, ws: true },
      "/v1/orders": privateData,
      "/gateway/v1/orders": {
        target: process.env.ORDER_GATEWAY_URL || "http://127.0.0.1:8081",
        rewrite: (path) => path.slice("/gateway".length),
      },
      "/v1/ws/market": { target, ws: true },
      "/v1/book/": target,
      "/v1/candles/": target,
    },
  },
});
