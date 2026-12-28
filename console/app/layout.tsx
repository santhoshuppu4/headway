import type { Metadata } from "next";
import "./globals.css";

export const metadata: Metadata = {
  title: "headway · live MBTA reliability",
  description: "Stopped vehicles, late trips and rider alerts across the MBTA, live.",
};

export default function RootLayout({ children }: { children: React.ReactNode }) {
  return (
    <html lang="en">
      <body>{children}</body>
    </html>
  );
}
