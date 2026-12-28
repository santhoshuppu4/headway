import type { NextConfig } from "next";

const config: NextConfig = {
  reactStrictMode: true,
  // A self-contained server for the container image; `next dev` ignores it.
  output: "standalone",
  // The development badge sits over the map legend.
  devIndicators: false,
};

export default config;
