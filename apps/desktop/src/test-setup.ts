import "@testing-library/jest-dom/vitest";
import { cleanup } from "@solidjs/testing-library";
import { afterEach } from "vitest";

// Vitest's globals are off, so the library cannot register its own cleanup.
afterEach(() => {
  cleanup();
});
