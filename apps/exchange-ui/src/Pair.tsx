import { useState } from "react";
export function Coin({ base }: { base: string }) {
  return (
    <span className={"coin " + base}>
      {base === "BTC" ? "₿" : base === "ETH" ? "♦" : base[0]}
    </span>
  );
}
export function useFavorites() {
  const [stars, setStars] = useState(
    () =>
      new Set(
        (localStorage.getItem("favorites") || "").split(",").filter(Boolean),
      ),
  );
  const toggle = (s: string) => {
    const next = new Set(stars);
    if (!next.delete(s)) next.add(s);
    setStars(next);
    localStorage.setItem("favorites", [...next].join(","));
  };
  return { stars, toggle };
}
