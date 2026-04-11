/** @type {import('tailwindcss').Config} */
export default {
  content: ["./index.html", "./src/**/*.{ts,tsx}"],
  theme: {
    extend: {
      colors: {
        bg: {
          DEFAULT: "#0b0f1a",
          elevated: "#121828",
          card: "#171e32",
        },
        accent: {
          DEFAULT: "#6ee7b7",
          muted: "#2dd4bf",
          dim: "#14b8a6",
        },
        ink: {
          DEFAULT: "#e2e8f0",
          dim: "#94a3b8",
          faint: "#475569",
        },
        state: {
          ok: "#22c55e",
          warn: "#f59e0b",
          err: "#ef4444",
        },
      },
      fontFamily: {
        sans: ["Inter", "ui-sans-serif", "system-ui"],
        mono: ["JetBrains Mono", "monospace"],
      },
    },
  },
  plugins: [],
};
