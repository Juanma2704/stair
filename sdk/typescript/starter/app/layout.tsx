// SPDX-License-Identifier: Apache-2.0
import type { Metadata } from "next";
import type { ReactNode } from "react";

export const metadata: Metadata = { title: "Notes" };

export default function Layout({ children }: { children: ReactNode }) {
  return (
    <html lang="en">
      <body style={{ margin: "4rem auto", maxWidth: "36rem", padding: "0 1rem", fontFamily: "system-ui, sans-serif" }}>{children}</body>
    </html>
  );
}
