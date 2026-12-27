const launch = document.querySelector("#launch");
const statusText = document.querySelector("#status");
const message = document.querySelector("#message");

async function read(url) {
  const response = await fetch(url, {
    signal: AbortSignal.timeout(8000),
    cache: "no-store",
    credentials: "omit",
    redirect: "error",
  });
  if (!response.ok) throw new Error("Unavailable");
  return response.json();
}

let checking = false;
async function check() {
  if (checking || document.hidden) return;
  checking = true;
  try {
    const { origin } = await read(
      "./live.json?t=" + Math.floor(Date.now() / 30000),
    );
    if (
      typeof origin !== "string" ||
      !/^https:\/\/[a-z0-9-]+\.trycloudflare\.com$/.test(origin)
    )
      throw new Error("Invalid origin");
    const book = await read(origin + "/v1/book/BTC-USD");
    if (
      book.symbol !== "BTC-USD" ||
      !Array.isArray(book.bids) ||
      !Array.isArray(book.asks)
    )
      throw new Error("Invalid book");
    launch.href = origin + "/trade/BTC-USD";
    launch.removeAttribute("aria-disabled");
    statusText.dataset.state = "up";
    statusText.textContent = "Exchange online";
    message.textContent = "Simulated trading only. No real funds.";
  } catch {
    launch.removeAttribute("href");
    launch.setAttribute("aria-disabled", "true");
    statusText.dataset.state = "down";
    statusText.textContent = "Demo unreachable";
    message.textContent =
      "Retrying automatically. You can still explore the preview.";
  } finally {
    checking = false;
  }
}
check();
setInterval(check, 30000);
document.addEventListener("visibilitychange", check);
